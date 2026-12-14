package io.multipaper.shreddedpaper.threading;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.google.common.collect.Lists;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerChunkCache;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.entity.Entity;
import net.minecraft.world.entity.MobCategory;
import net.minecraft.world.level.Level;
import net.minecraft.world.level.NaturalSpawner;
import net.minecraft.world.level.chunk.LevelChunk;
import io.multipaper.shreddedpaper.region.LevelChunkRegion;
import org.bukkit.craftbukkit.entity.CraftEntity;
import org.bukkit.craftbukkit.util.CraftSpawnCategory;
import org.bukkit.entity.SpawnCategory;
import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public class ShreddedPaperChunkTicker {

    private static final Logger LOGGER = LogUtils.getClassLogger();

    private static final ThreadLocal<LevelChunkRegion> currentlyTickingRegion = new ThreadLocal<>();
    private static final Runnable NO_TICK_PROBE = () -> {};

    private final ServerChunkCache serverChunkCache;

    private final List<Entity> trackedEntitiesWorkerList = new ArrayList<>(); // Re-usable list for processing tracked entities in parallel

    public ShreddedPaperChunkTicker(ServerChunkCache serverChunkCache) {
        this.serverChunkCache = serverChunkCache;
    }

    public CompletableFuture<Void> tickChunks(final List<MobCategory> filteredSpawningCategories, final NaturalSpawner.SpawnState spawnState) {
        ServerLevel level = this.serverChunkCache.chunkMap.level;
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        io.multipaper.shreddedpaper.loom.LoomRegionRuntime loom = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();

        level.getChunkSource().tickingRegions.forEach(region -> {
            if (skipUnownedRegion(level, region, loom)) {
                return;
            }
            futures.add(this.tickRegion(level, region, filteredSpawningCategories, spawnState, true));
        });

        CompletableFuture<Void> future = CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));

        // Lease/tick futures may complete on loom-region-io. managedBlock requires a
        // ShreddedPaperTickThread worker: running it on level.levelThread itself can deadlock while
        // Region locks are held, so resume on the shared tick executor instead.
        if (ShreddedPaperConfiguration.get().optimizations.processTrackQueueInParallel) {
            future = future.thenComposeAsync(v -> this.processTrackQueueInParallel(level), ShreddedPaperTickThread.getExecutor());
        }

        if (ShreddedPaperConfiguration.get().optimizations.flushQueueInParallel) {
            future = future.thenComposeAsync(v -> this.flushQueueInParallel(level), ShreddedPaperTickThread.getExecutor());
        }

        return future;
    }

    private static boolean skipUnownedRegion(ServerLevel level, LevelChunkRegion region,
                                             io.multipaper.shreddedpaper.loom.LoomRegionRuntime loom) {
        if (io.multipaper.shreddedpaper.loom.LoomPlayerMigration.isRegionQuiesced(
                WorldUtil.getWorldName(level), region.getRegionPos())) {
            return true;
        }
        if (loom == null || loom.owns(region.getRegionPos())) {
            return false;
        }
        // Empty foreign Regions stay isolated; a player here would otherwise never tick again.
        io.multipaper.shreddedpaper.loom.LoomGameplayAdmission.handleRegionFailure(level, region.getRegionPos(),
                region.getPlayers().size(), new io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException(
                        WorldUtil.getWorldName(level), region.getRegionPos().x, region.getRegionPos().z,
                        "Region center is not listed in loom.owned-regions"));
        return true;
    }

    /** processTrackQueue has been renamed to newTrackerTick */
    private CompletableFuture<Void> processTrackQueueInParallel(ServerLevel level) {
        level.getChunkSource().mainThreadProcessor.managedBlock(() -> level.chunkScheduler.getRegionLocker().globalLock().tryWriteLock() != 0);
        CompletableFuture<Void> allFuture = CompletableFuture.completedFuture(null);
        try {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            io.multipaper.shreddedpaper.loom.LoomRegionRuntime loom = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();

            trackedEntitiesWorkerList.clear();
            level.getChunkSource().tickingRegions.forEach(
                    region -> {
                        if (skipUnownedRegion(level, region, loom)) {
                            return;
                        }
                        region.forEachTrackedEntity(trackedEntitiesWorkerList::add);
                    }
            );

            List<List<Entity>> trackedEntitiesTasks = Lists.partition(trackedEntitiesWorkerList, Math.max(1, trackedEntitiesWorkerList.size() / ShreddedPaperTickThread.THREAD_COUNT / 3));
            for (List<Entity> trackedEntities : trackedEntitiesTasks) {
                if (trackedEntities.isEmpty()) continue;
                futures.add(CompletableFuture.runAsync(() -> trackedEntities.forEach(ShreddedPaperEntityTicker::processTrackQueue), ShreddedPaperTickThread.getExecutor()));
            }

            allFuture = allFuture.thenCompose(v -> CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)));
            return allFuture;
        } finally {
            allFuture.whenComplete((v, e) -> level.chunkScheduler.getRegionLocker().globalLock().tryUnlockWrite());
        }
    }

    private CompletableFuture<Void> flushQueueInParallel(ServerLevel level) {
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        List<List<ServerPlayer>> playersTasks = Lists.partition(new ArrayList<>(level.players()), Math.max(1, level.players().size() / ShreddedPaperTickThread.THREAD_COUNT / 3));
        for (List<ServerPlayer> players : playersTasks) {
            if (players.isEmpty()) continue;
            futures.add(CompletableFuture.runAsync(() -> players.forEach(player -> player.connection.connection.flushQueue()), ShreddedPaperTickThread.getExecutor()));
        }

        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /**
     * Runs one Region tick behind the Loom lease and write fence.
     *
     * <p>Ownership and acquisition failures skip an empty Region without crashing the chunk system.
     * An occupied Region instead requests fail-stop shutdown, because skipping it would freeze a
     * player. Every other failure keeps the existing chunk-system crash semantics.</p>
     *
     * @param isolateOwnershipFailure true for the chunk tick batch, where a skipped Region must
     *                               not fail the whole world tick; false for direct probes, which
     *                               must observe the typed failure
     */
    private CompletableFuture<Void> tickRegion(final ServerLevel level, final LevelChunkRegion region, final List<MobCategory> filteredSpawningCategories, final NaturalSpawner.SpawnState spawnState, final boolean isolateOwnershipFailure) {
        return this.tickRegion(level, region, filteredSpawningCategories, spawnState, isolateOwnershipFailure,
                NO_TICK_PROBE, NO_TICK_PROBE);
    }

    private CompletableFuture<Void> tickRegion(final ServerLevel level, final LevelChunkRegion region,
                                               final List<MobCategory> filteredSpawningCategories,
                                               final NaturalSpawner.SpawnState spawnState,
                                               final boolean isolateOwnershipFailure,
                                               final Runnable tickStarted, final Runnable tickCompleted) {
        if (io.multipaper.shreddedpaper.loom.LoomPlayerMigration.isRegionQuiesced(
                WorldUtil.getWorldName(level), region.getRegionPos())) {
            return CompletableFuture.completedFuture(null);
        }
        io.multipaper.shreddedpaper.loom.LoomRegionRuntime loom = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();
        final String worldName = WorldUtil.getWorldName(level);
        final CompletableFuture<Void> ready;
        if (loom == null) {
            ready = ShreddedPaperConfiguration.get().loom.enabled
                    ? CompletableFuture.failedFuture(new io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException(
                            worldName, region.getRegionPos().x, region.getRegionPos().z,
                            "Loom is enabled but its Region runtime is unavailable"))
                    : CompletableFuture.completedFuture(null);
        } else if (!loom.owns(region.getRegionPos())) {
            ready = CompletableFuture.failedFuture(new io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException(
                    worldName, region.getRegionPos().x, region.getRegionPos().z,
                    "Region center is not listed in loom.owned-regions"));
        } else {
            ready = loom.awaitWritable(worldName, region.getRegionPos());
        }
        return ready.thenCompose(unused -> level.chunkScheduler.schedule(region.getRegionPos(),
                () -> this._tickRegion(level, region, filteredSpawningCategories, spawnState, tickStarted, tickCompleted)))
                .handle((ignored, error) -> {
            if (error == null) {
                return null;
            }
            io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException ownershipFailure =
                    io.multipaper.shreddedpaper.loom.LoomRegionRuntime.ownershipFailure(error);
            if (ownershipFailure != null) {
                boolean occupied = io.multipaper.shreddedpaper.loom.LoomGameplayAdmission.handleRegionFailure(
                        level, region.getRegionPos(), region.getPlayers().size(), ownershipFailure);
                if (!occupied) {
                    // An empty foreign/failed Region remains isolated from the rest of the world tick.
                    LOGGER.warn("Skipping Loom Region tick for {}: {}", region.getRegionPos(), ownershipFailure.getMessage());
                }
                if (isolateOwnershipFailure) {
                    return null;
                }
                throw ownershipFailure;
            }
            LOGGER.error("Exception ticking region {}", region.getRegionPos(), error);
            MinecraftServer.getServer().moonrise$setChunkSystemCrash(new RuntimeException("Ticking thread crash while ticking region " + region.getRegionPos(), error));
            throw error instanceof java.util.concurrent.CompletionException completion
                    ? completion : new java.util.concurrent.CompletionException(error);
        });
    }

    /** Test hook: use the same lease wait, lock, guard, and body as tickChunks(). */
    public CompletableFuture<Void> tickRegionForTest(ServerLevel level, LevelChunkRegion region) {
        return this.tickRegionForTest(level, region, NO_TICK_PROBE, NO_TICK_PROBE);
    }

    /**
     * Test-only observation inside the real Region lock. {@code tickStarted} runs only after every
     * ownership check and immediately before the first tick-body operation; {@code tickCompleted}
     * runs after the successful body, before the Region lock is released.
     */
    public CompletableFuture<Void> tickRegionForTest(ServerLevel level, LevelChunkRegion region,
                                                     Runnable tickStarted, Runnable tickCompleted) {
        return this.tickRegion(level, region, java.util.List.of(), null, false, tickStarted, tickCompleted);
    }

    public static boolean isCurrentlyTickingRegion(Level level, RegionPos regionPos) {
        LevelChunkRegion region = currentlyTickingRegion.get();
        return region != null && level.equals(region.getLevel()) && regionPos.equals(region.getRegionPos());
    }

    private void _tickRegion(final ServerLevel level, final LevelChunkRegion region,
                             final List<MobCategory> filteredSpawningCategories,
                             final NaturalSpawner.SpawnState spawnState,
                             final Runnable tickStarted, final Runnable tickCompleted) {
        io.multipaper.shreddedpaper.loom.LoomWriteFence.TickEpochScope tickEpochScope = null;
        try {
            currentlyTickingRegion.set(region);

            if (!(ShreddedPaperTickThread.isShreddedPaperTickThread())) {
                throw new IllegalStateException("Ticking region " + WorldUtil.getWorldName(level) + " " + region.getRegionPos() + " outside of ShreddedPaperTickThread!");
            }

            io.multipaper.shreddedpaper.loom.LoomRegionRuntime loom = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();
            if (loom != null) {
                if (!loom.owns(region.getRegionPos())) {
                    throw new io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException(
                            WorldUtil.getWorldName(level), region.getRegionPos().x, region.getRegionPos().z,
                            "Region center is not listed in loom.owned-regions");
                }
                tickEpochScope = loom.requireWritable(WorldUtil.getWorldName(level), region.getRegionPos(),
                        level.chunkScheduler.getRegionLocker().getLockedRegions());
            } else if (ShreddedPaperConfiguration.get().loom.enabled) {
                throw new io.multipaper.shreddedpaper.loom.LoomRegionRuntime.RegionNotAssignedException(
                        WorldUtil.getWorldName(level), region.getRegionPos().x, region.getRegionPos().z,
                        "Loom is enabled but its Region runtime is unavailable");
            }

            tickStarted.run();
            ShreddedPaperChangesBroadcaster.setAsWorkerThread();

            while (region.getInternalTaskQueue().executeTask()) ;

            level.moonrise$getChunkTaskScheduler().chunkHolderManager.processUnloads(region);

            region.forEachTickingEntity(entity -> {
                CraftEntity bukkitEntity = entity.getBukkitEntityRaw();
                if (bukkitEntity != null && !entity.isRemoved()) { // Entity could have been removed by another entity's task
                    bukkitEntity.taskScheduler.executeTick();
                }
            });

            region.tickTasks();

            if (level.tickRateManager().runsNormally()) {
                level.handlingTickThreadLocal.set(true);

                level.blockTicks.tick(region.getRegionPos(), level.getGameTime(), level.paperConfig().environment.maxBlockTicks, level::tickBlock);
                level.fluidTicks.tick(region.getRegionPos(), level.getGameTime(), level.paperConfig().environment.maxBlockTicks, level::tickFluid);

                region.forEach(chunk -> this._tickChunk(region, level, chunk, filteredSpawningCategories, spawnState));

                level.runBlockEvents(region);

                level.handlingTickThreadLocal.set(false);
            }

            region.forEachTickingEntity(ShreddedPaperEntityTicker::tickEntity);

            if (!ShreddedPaperConfiguration.get().optimizations.processTrackQueueInParallel) region.forEachTrackedEntity(ShreddedPaperEntityTicker::processTrackQueue);

            level.tickBlockEntities(region.tickingBlockEntities, region.pendingBlockEntityTickers);

            region.getPlayers().forEach(ShreddedPaperPlayerTicker::tickPlayer);

            while (region.getInternalTaskQueue().executeTask()) ;

            ShreddedPaperChangesBroadcaster.broadcastChanges();

            if (region.isEmpty()) {
                level.getChunkSource().tickingRegions.remove(region.getRegionPos());
            }
            if (loom != null) {
                loom.revalidateWritable(WorldUtil.getWorldName(level), region.getRegionPos(),
                        level.chunkScheduler.getRegionLocker().getLockedRegions());
            }
            tickCompleted.run();
        } finally {
            try {
                if (tickEpochScope != null) {
                    tickEpochScope.close();
                }
            } finally {
                currentlyTickingRegion.remove();
            }
        }
    }

    private void _tickChunk(final LevelChunkRegion levelChunkRegion, final ServerLevel world, final LevelChunk levelChunk, final List<MobCategory> filteredSpawningCategories, final NaturalSpawner.SpawnState spawnState) {
        if (levelChunk.moonrise$getChunkHolder().vanillaChunkHolder.hasChangesToBroadcast())
            ShreddedPaperChangesBroadcaster.add(levelChunk.moonrise$getChunkHolder().vanillaChunkHolder); // ShreddedPaper

        // ShreddedPaper start - clear chunk packet cache
        if (levelChunk.cachedChunkPacket != null && levelChunk.cachedChunkPacketLastAccessed < world.getGameTime() - ShreddedPaperConfiguration.get().optimizations.chunkPacketCaching.expireAfter) {
            levelChunk.cachedChunkPacket = null;
        }
        // ShreddedPaper end - clear chunk packet cache

        if (!levelChunk.moonrise$getChunkHolder().isEntityTickingReady()) {
            return;
        }

        if (spawnState != null && levelChunkRegion.isPlayerTickingRequested(levelChunk.getPos())) {
            this._tickSpawningChunk(world, levelChunk, filteredSpawningCategories, spawnState);
        }

        final int randomTickSpeed = world.getGameRules().get(net.minecraft.world.level.gamerules.GameRules.RANDOM_TICK_SPEED);
        world.tickChunk(levelChunk, randomTickSpeed);
    }

    private void _tickSpawningChunk(final ServerLevel world, final LevelChunk levelChunk, final List<MobCategory> filteredSpawningCategories, final NaturalSpawner.SpawnState spawnState) {
        if (!world.getChunkSource().chunkMap.isChunkNearPlayer(world.getChunkSource().chunkMap, levelChunk.getPos(), levelChunk)) {
            return;
        }

        world.getChunkSource().tickSpawningChunk(levelChunk, filteredSpawningCategories, spawnState);
    }

    public static boolean willTrySpawnMobsThisTick(final ServerLevel level) {
        for (MobCategory mobCategory : NaturalSpawner.SPAWNING_CATEGORIES) {
            SpawnCategory spawnCategory = CraftSpawnCategory.toBukkit(mobCategory);
            if (CraftSpawnCategory.isValidForLimits(spawnCategory)) {
                if (level.ticksPerSpawnCategory.getLong(spawnCategory) != 0 && level.getLevelData().getGameTime() % level.ticksPerSpawnCategory.getLong(spawnCategory) == 0) {
                    return true;
                }
            }
        }
        return false;
    }

}
