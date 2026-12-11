package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.TickThread;
import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import ca.spottedleaf.concurrentutil.util.Priority;
import io.multipaper.shreddedpaper.region.LevelChunkRegion;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.LevelChunk;
import net.minecraft.world.level.chunk.status.ChunkStatus;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Restore through Moonrise's real unload and load lifecycle, inside one Region write lock. */
public final class LoomRegionRestore {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final long DRAIN_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);

    private LoomRegionRestore() {
    }

    public static Result restore(ServerLevel level, RegionPos region, LoomRegionCheckpoint.Capture checkpoint,
                                 long probeTicket) {
        return restore(level, region, checkpoint, probeTicket, 0L, null);
    }

    public static Result restore(ServerLevel level, RegionPos region, LoomRegionCheckpoint.Capture checkpoint,
                                 long probeTicket, Runnable afterProbeGateRelease) {
        return restore(level, region, checkpoint, probeTicket, 0L, afterProbeGateRelease);
    }

    public static Result restore(ServerLevel level, RegionPos region, LoomRegionCheckpoint.Capture checkpoint,
                                 long probeTicket, long targetEpoch, Runnable afterProbeGateRelease) {
        return restore(level, region, checkpoint, probeTicket, targetEpoch, afterProbeGateRelease, 0L);
    }

    /** A positive startup deadline is absolute; zero retains the explicit restore's legacy bounds. */
    static Result restore(ServerLevel level, RegionPos region, LoomRegionCheckpoint.Capture checkpoint,
                          long probeTicket, long targetEpoch, Runnable afterProbeGateRelease, long deadlineNanos) {
        if (deadlineNanos != 0L) {
            requireRemaining(deadlineNanos);
        }
        TickThread.ensureTickThread("Loom checkpoint restore must run on a tick thread");
        if (!level.chunkScheduler.getRegionLocker().hasWriteLock(region)) {
            throw new IllegalStateException("Loom checkpoint restore requires the Region write lock");
        }
        if (!level.players().isEmpty()) {
            throw new IllegalStateException("isolated checkpoint restore requires no online players");
        }
        CompoundTag root = checkpoint.data();
        if (!checkpoint.world().equals(WorldUtil.getWorldName(level))
                || root.getIntOr("RegionX", Integer.MIN_VALUE) != region.x
                || root.getIntOr("RegionZ", Integer.MIN_VALUE) != region.z
                || root.getIntOr("RegionShift", -1) != RegionPos.REGION_SHIFT) {
            throw new IllegalArgumentException("checkpoint does not belong to this world and Region");
        }
        long oldEpoch = LoomWriteFence.capture(level, region.getLowerChunkX(), region.getLowerChunkZ());
        final long newEpoch;
        if (targetEpoch > 0) {
            if (checkpoint.epoch() != targetEpoch - 1) {
                throw new IllegalStateException("checkpoint epoch " + checkpoint.epoch()
                        + " does not match the authority epoch " + targetEpoch);
            }
            if (oldEpoch > targetEpoch) {
                throw new IllegalStateException("local epoch " + oldEpoch
                        + " is ahead of the authority epoch " + targetEpoch);
            }
            newEpoch = LoomWriteFence.activateSharedRegion(
                    WorldUtil.getWorldName(level), region.x, region.z, targetEpoch);
        } else {
            long restoreEpoch = Math.max(oldEpoch, checkpoint.epoch()) + 1;
            if (LoomWriteFence.hasSharedAuthorizer(WorldUtil.getWorldName(level), region.x, region.z)) {
                throw new IllegalStateException("standalone restore cannot advance a shared-authority epoch");
            } else if (LoomWriteFence.hasAuthorizer(level, region)) {
                newEpoch = LoomWriteFence.activateLocalProbeRegion(
                        WorldUtil.getWorldName(level), region.x, region.z, restoreEpoch);
            } else if (oldEpoch == 0) {
                // Only a previously unfenced, open Region may enter standalone local-probe mode.
                newEpoch = LoomWriteFence.armLocalProbeRegion(
                        WorldUtil.getWorldName(level), region.x, region.z, restoreEpoch);
            } else {
                throw new IllegalStateException("local restore cannot downgrade a previously fenced Region");
            }
        }
        LoomWriteFence.releaseProbeGate();
        if (afterProbeGateRelease != null) {
            afterProbeGateRelease.run();
        }
        drain(level, deadlineNanos);
        ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
        LevelChunkRegion tickingRegion = level.getChunkSource().tickingRegions.getOrCreate(region);
        removeProbeTickets(level, region, manager, probeTicket);
        manager.processTicketUpdates();
        processFullStatusChanges(level, region, manager);

        long deadline = deadline(deadlineNanos);
        while (true) {
            manager.processUnloads(tickingRegion);
            drain(level, deadlineNanos);
            if (allHoldersEmpty(level, region, manager)) {
                break;
            }
            if (System.nanoTime() >= deadline) {
                logUnloadedHolders(level, region, manager, tickingRegion);
                throw new IllegalStateException("timed out unloading Region for checkpoint restore");
            }
            // UNKNOWN is a one-ticket-delay marker created by ticket removal. Only
            // ChunkHolderManager.tick() expires it; processTicketUpdates alone does not.
            manager.tick();
            processFullStatusChanges(level, region, manager);
            sleepBriefly(deadline);
        }

        CompoundTag chunks = root.getCompound("Chunks").orElseThrow();
        for (String key : chunks.keySet()) {
            if (deadlineNanos != 0L) {
                requireRemaining(deadlineNanos);
            }
            long packed = Long.parseLong(key);
            int chunkX = ChunkPos.getX(packed);
            int chunkZ = ChunkPos.getZ(packed);
            CompoundTag entry = chunks.getCompound(key).orElseThrow();
            CompoundTag chunk = entry.getCompound("Chunk").orElseThrow();
            MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, chunk,
                    MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, Priority.HIGHEST);
            CompoundTag entities = entry.getCompound("Entities").orElse(null);
            MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, entities,
                    MoonriseRegionFileIO.RegionFileType.ENTITY_DATA, Priority.HIGHEST);
            CompoundTag poi = entry.getCompound("POI").orElse(null);
            MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, poi,
                    MoonriseRegionFileIO.RegionFileType.POI_DATA, Priority.HIGHEST);
        }
        drain(level, deadlineNanos);
        try {
            MoonriseRegionFileIO.flushRegionStorages(level);
        } catch (IOException exception) {
            throw new IllegalStateException("cannot flush restored Region storage", exception);
        }
        if (deadlineNanos != 0L) {
            requireRemaining(deadlineNanos);
        }

        int ticketLevel = ChunkTaskScheduler.getTicketLevel(ChunkStatus.FULL);
        int loaded = 0;
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                if (deadlineNanos != 0L) {
                    requireRemaining(deadlineNanos);
                }
                ChunkAccess chunk = level.getChunkSource().getChunk(x, z, ChunkStatus.FULL, true);
                if (!(chunk instanceof LevelChunk) || !chunk.canBeSerialized()) {
                    throw new IllegalStateException("restored chunk did not reload as a full serializable chunk " + x + "," + z);
                }
                manager.addTicketAtLevel(ChunkTaskScheduler.CHUNK_LOAD, new ChunkPos(x, z), ticketLevel, probeTicket);
                loaded++;
            }
        }
        manager.processTicketUpdates();
        if (deadlineNanos != 0L) {
            requireRemaining(deadlineNanos);
        }
        return new Result(newEpoch, loaded);
    }

    private static void removeProbeTickets(ServerLevel level, RegionPos region, ChunkHolderManager manager, long ticket) {
        int ticketLevel = ChunkTaskScheduler.getTicketLevel(ChunkStatus.FULL);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                manager.removeTicketAtLevel(ChunkTaskScheduler.CHUNK_LOAD, new ChunkPos(x, z), ticketLevel, ticket);
            }
        }
    }

    private static void processFullStatusChanges(ServerLevel level, RegionPos region, ChunkHolderManager manager) {
        ArrayDeque<NewChunkHolder> pending = new ArrayDeque<>();
        Set<NewChunkHolder> queued = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int x = region.getLowerChunkX() - RegionPos.REGION_SIZE; x <= region.getUpperChunkX() + RegionPos.REGION_SIZE; x++) {
            for (int z = region.getLowerChunkZ() - RegionPos.REGION_SIZE; z <= region.getUpperChunkZ() + RegionPos.REGION_SIZE; z++) {
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (holder != null && queued.add(holder)) {
                    pending.add(holder);
                }
            }
        }
        int processed = 0;
        while (!pending.isEmpty()) {
            if (++processed > 4096) {
                throw new IllegalStateException("too many full-status changes during checkpoint unload");
            }
            NewChunkHolder holder = pending.removeFirst();
            List<NewChunkHolder> changed = new ArrayList<>();
            holder.handleFullStatusChange(changed);
            for (NewChunkHolder next : changed) {
                if (queued.add(next)) {
                    pending.add(next);
                }
            }
        }
    }

    private static void logUnloadedHolders(ServerLevel level, RegionPos region, ChunkHolderManager manager,
                                           LevelChunkRegion tickingRegion) {
        LOGGER.warn("LOOM_RESTORE_UNLOAD_TIMEOUT region={} unloadQueue={}", region, tickingRegion.unloadQueue.size());
        for (int x = region.getLowerChunkX() - RegionPos.REGION_SIZE; x <= region.getUpperChunkX() + RegionPos.REGION_SIZE; x++) {
            for (int z = region.getLowerChunkZ() - RegionPos.REGION_SIZE; z <= region.getUpperChunkZ() + RegionPos.REGION_SIZE; z++) {
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (holder != null) {
                    LOGGER.warn("LOOM_RESTORE_HOLDER chunk={},{} ticket={} safe={} status={} chunk={} entity={} poi={} debug={}",
                            x, z, holder.getTicketLevel(), holder.isSafeToUnload(), holder.getChunkStatus(),
                            holder.getCurrentChunk() != null, holder.getEntityChunk() != null, holder.getPoiChunk() != null,
                            manager.getTicketsAt(x, z));
                }
            }
        }
    }

    private static boolean allHoldersEmpty(ServerLevel level, RegionPos region, ChunkHolderManager manager) {
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (holder != null && (holder.isSafeToUnload() != null
                        || holder.getCurrentChunk() != null || holder.getEntityChunk() != null || holder.getPoiChunk() != null)) {
                    return false;
                }
            }
        }
        return true;
    }

    static void drain(ServerLevel level) {
        drain(level, 0L);
    }

    private static void drain(ServerLevel level, long startupDeadlineNanos) {
        if (startupDeadlineNanos != 0L) {
            requireRemaining(startupDeadlineNanos);
        }
        ChunkSystemServerLevel chunkLevel = (ChunkSystemServerLevel) level;
        long deadline = deadline(startupDeadlineNanos);
        while (chunkLevel.moonrise$getChunkDataController().getTotalWorkingTasks() != 0
                || chunkLevel.moonrise$getEntityChunkDataController().getTotalWorkingTasks() != 0
                || chunkLevel.moonrise$getPoiChunkDataController().getTotalWorkingTasks() != 0) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("timed out draining Moonrise writes");
            }
            sleepBriefly(deadline);
        }
        try {
            MoonriseRegionFileIO.flushRegionStorages(level);
        } catch (IOException exception) {
            throw new IllegalStateException("cannot flush Moonrise storage", exception);
        }
        if (startupDeadlineNanos != 0L) {
            requireRemaining(startupDeadlineNanos);
        }
    }

    private static long deadline(long startupDeadlineNanos) {
        return startupDeadlineNanos != 0L ? startupDeadlineNanos : System.nanoTime() + DRAIN_TIMEOUT_NANOS;
    }

    private static void requireRemaining(long deadlineNanos) {
        if (deadlineNanos - System.nanoTime() <= 0L) {
            throw new IllegalStateException("WorldStore startup restore deadline exceeded");
        }
    }

    private static void sleepBriefly(long deadlineNanos) {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
            return;
        }
        try {
            TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(5), remaining));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while draining Moonrise state", exception);
        }
    }

    public record Result(long epoch, int loadedChunks) {
    }
}
