package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.core.BlockPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.block.Block;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.block.state.BlockState;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.LevelChunk;
import net.minecraft.world.level.chunk.storage.SerializableChunkData;

import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Console-only, disposable-world WorldStore save probe. Only an explicitly armed unique
 * CHUNK_DATA write crosses the durable commit boundary; ordinary Moonrise writes never do.
 */
public final class LoomWorldStoreProbe {
    static final String MARKER_TAG = "LoomWorldStoreProbeOperation";
    private static final int FIXTURE_Y = 80;
    private static final long PROBE_TIMEOUT_SECONDS = 30L;
    private static final Object SAVE_LOCK = new Object();
    private static final Map<LoomWorldStoreOperation.Key, LoomWorldStoreOperation> SAVES = new HashMap<>();
    private static final Map<LoomWorldStoreOperation.Key, CompletableFuture<String>> SAVE_RESULTS = new HashMap<>();
    private static final AtomicReference<LoomWorldStoreOperation> ACTIVE_SAVE = new AtomicReference<>();
    private static final AtomicReference<LoomWorldStoreOperation> COMMIT_HOOK = new AtomicReference<>();

    private LoomWorldStoreProbe() {
    }

    public static CompletableFuture<String> save(ServerLevel level, RegionPos region, UUID operationId,
                                                  long previousSequence, String fixtureName) {
        Fixture fixture = Fixture.parse(fixtureName);
        String validation = validate(level, region, fixture, previousSequence);
        if (validation != null || operationId == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    validation == null ? "WorldStore operation UUID is required" : validation));
        }

        final LoomWorldStoreOperation operation;
        final CompletableFuture<String> result = new CompletableFuture<>();
        try {
            synchronized (SAVE_LOCK) {
                LoomWorldStoreOperation.Key key = new LoomWorldStoreOperation.Key(
                        WorldUtil.getWorldName(level), region.x, region.z, operationId);
                LoomWorldStoreOperation existing = SAVES.get(key);
                if (existing != null) {
                    existing.requireSameRequest(region.getLowerChunkX(), region.getLowerChunkZ(), previousSequence, fixture);
                    CompletableFuture<String> existingResult = SAVE_RESULTS.get(key);
                    if (existingResult != null) {
                        return existingResult;
                    }
                }
                if (ACTIVE_SAVE.get() != null) {
                    return CompletableFuture.failedFuture(new IllegalStateException("another WorldStore save is already active"));
                }
                operation = existing == null
                        ? new LoomWorldStoreOperation(key, region.getLowerChunkX(), region.getLowerChunkZ(),
                        previousSequence, fixture, clientSettings().committer())
                        : existing;
                SAVES.put(key, operation);
                SAVE_RESULTS.put(key, result);
                if (!ACTIVE_SAVE.compareAndSet(null, operation)) {
                    SAVE_RESULTS.remove(key, result);
                    return CompletableFuture.failedFuture(new IllegalStateException("another WorldStore save is already active"));
                }
            }
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }

        runSave(level, region, operation).whenComplete((value, failure) -> {
            COMMIT_HOOK.compareAndSet(operation, null);
            ACTIVE_SAVE.compareAndSet(operation, null);
            synchronized (SAVE_LOCK) {
                if (failure != null) {
                    SAVE_RESULTS.remove(operation.key(), result);
                }
            }
            if (failure != null) {
                result.completeExceptionally(failure);
            } else {
                result.complete(value);
            }
        });
        return result;
    }

    private static CompletableFuture<String> runSave(ServerLevel level, RegionPos region,
                                                      LoomWorldStoreOperation operation) {
        long ticket = ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler.getNextChunkLoadId();
        CompletableFuture<String> execution = LoomCheckpointProbe.loadAndHold(level, region, ticket)
                .thenCompose(ignored -> LoomCheckpointProbe.scheduleCall(level, region,
                        () -> prepareSave(level, region, operation)))
                .thenApply(injected -> {
                    // This continuation is completed off the Region scheduler. Releasing the gate
                    // lets the I/O thread perform the bounded RPC; no Region/tick thread waits here.
                    injected.gate().release();
                    LoomWriteFence.CommitOutcome outcome;
                    try {
                        outcome = injected.gate().awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    } finally {
                        COMMIT_HOOK.compareAndSet(operation, null);
                    }
                    if (outcome != LoomWriteFence.CommitOutcome.COMMITTED) {
                        Throwable durableFailure = operation.commitFailure();
                        if (durableFailure != null) {
                            throw new IllegalStateException("WorldStore rejected the write before local finishWrite; outcome="
                                    + outcome, durableFailure);
                        }
                        throw new IllegalStateException("WorldStore probe local write ended with " + outcome);
                    }
                    operation.markLocallyCommitted();
                    return "LOOM_WORLDSTORE_COMMITTED epoch=" + operation.epoch()
                            + " sequence=" + operation.sequence()
                            + " fixture=" + operation.fixture().serializedName()
                            + " world=" + WorldUtil.getWorldName(level)
                            + " region=" + region.x + "," + region.z
                            + " chunk=" + operation.chunkX() + "," + operation.chunkZ()
                            + " operation=" + operation.key().operationId();
                });
        return execution.handle((value, failure) -> LoomCheckpointProbe.release(level, region, ticket)
                .handle((ignored, cleanupFailure) -> {
                    COMMIT_HOOK.compareAndSet(operation, null);
                    if (failure != null) {
                        if (cleanupFailure != null) {
                            failure.addSuppressed(cleanupFailure);
                        }
                        throw new CompletionException(failure);
                    }
                    if (cleanupFailure != null) {
                        throw new CompletionException(cleanupFailure);
                    }
                    return value;
                })).thenCompose(future -> future);
    }

    private static LoomCheckpointProbe.InjectedWrite prepareSave(ServerLevel level, RegionPos region,
                                                                  LoomWorldStoreOperation operation) {
        long epoch = ensureLocalEpoch(level, region);
        if (!operation.hasSnapshot()) {
            ChunkAccess loaded = level.getChunkSource().getChunkAtIfCachedImmediately(
                    region.getLowerChunkX(), region.getLowerChunkZ());
            if (!(loaded instanceof LevelChunk chunk) || !chunk.canBeSerialized()) {
                throw new IllegalStateException("WorldStore fixture chunk is not fully loaded and serializable");
            }
            BlockPos fixturePos = fixturePosition(level, region.getLowerChunkX(), region.getLowerChunkZ());
            setFixtureBlock(level, fixturePos, operation.fixture().block());
            operation.initializeSnapshot(epoch, SerializableChunkData.copyOf(level, chunk).write());
        } else if (operation.epoch() != epoch) {
            throw new IllegalStateException("WorldStore operation retry requires its original epoch " + operation.epoch()
                    + " instead of " + epoch);
        }

        if (!COMMIT_HOOK.compareAndSet(null, operation)) {
            throw new IllegalStateException("another WorldStore Moonrise commit hook is armed");
        }
        try {
            return LoomCheckpointProbe.injectWrite(level, operation.chunkX(), operation.chunkZ(),
                    operation.snapshot(), operation.epoch(), operation.key().operationId().toString());
        } catch (Throwable throwable) {
            COMMIT_HOOK.compareAndSet(operation, null);
            throw throwable;
        }
    }

    /** Called only from Moonrise's actual CHUNK_DATA beginCommit/finishWrite boundary. */
    public static void commitAtBoundary(ServerLevel level, int chunkX, int chunkZ, long epoch, CompoundTag data) {
        LoomWorldStoreOperation operation = COMMIT_HOOK.get();
        if (operation == null || data == null) {
            return;
        }
        String marker = data.getStringOr(MARKER_TAG, "");
        if (marker.isEmpty() || !operation.key().operationId().toString().equals(marker)) {
            return;
        }
        if (!operation.key().world().equals(WorldUtil.getWorldName(level))
                || operation.chunkX() != chunkX || operation.chunkZ() != chunkZ) {
            throw new IllegalStateException("WorldStore probe marker reached the wrong world or chunk");
        }
        // This synchronous call runs on the Moonrise I/O thread with a client-side deadline. A
        // failure throws before finishWrite, so the local write cannot be acknowledged as successful.
        operation.commit(epoch, data);
    }

    /** The single fixture block in the Region's lower-left chunk, shared by save and restore. */
    static BlockPos fixturePosition(ServerLevel level, int chunkX, int chunkZ) {
        return new BlockPos(chunkX * 16, FIXTURE_Y, chunkZ * 16);
    }

    private static String validate(ServerLevel level, RegionPos region, Fixture fixture, long previousSequence) {
        if (level == null || region == null || fixture == null) {
            return "WorldStore probe requires a level, Region and stone|gold fixture";
        }
        if (!ShreddedPaperConfiguration.get().loom.worldStoreProbeEnabled) {
            return "WorldStore probe is disabled";
        }
        if (!level.players().isEmpty()) {
            return "WorldStore probe requires no online players";
        }
        if (RegionPos.REGION_SIZE != 8 || RegionPos.REGION_SHIFT != 3) {
            return "WorldStore probe requires an 8x8 Region";
        }
        if (previousSequence < 0L) {
            return "WorldStore previous sequence must be non-negative";
        }
        return null;
    }

    private static long ensureLocalEpoch(ServerLevel level, RegionPos region) {
        String world = WorldUtil.getWorldName(level);
        if (LoomWriteFence.hasSharedAuthorizer(world, region.x, region.z)) {
            throw new IllegalStateException("WorldStore probe requires an isolated local-probe fence, not a shared runtime Region");
        }
        long epoch = LoomWriteFence.capture(level, region.getLowerChunkX(), region.getLowerChunkZ());
        if (epoch == 0L) {
            return LoomWriteFence.armLocalProbeRegion(world, region.x, region.z, 1L);
        }
        if (epoch < 0L || !LoomWriteFence.hasAuthorizer(world, region.x, region.z)) {
            throw new IllegalStateException("WorldStore probe cannot use an unauthenticated fenced Region");
        }
        return epoch;
    }

    private static void setFixtureBlock(ServerLevel level, BlockPos pos, Block block) {
        BlockState expected = block.defaultBlockState();
        if (!level.getBlockState(pos).equals(expected) && !level.setBlock(pos, expected, 3)) {
            throw new IllegalStateException("cannot place WorldStore fixture at " + pos);
        }
        if (!level.getBlockState(pos).equals(expected)) {
            throw new IllegalStateException("WorldStore fixture did not reach its expected state at " + pos);
        }
    }

    private static ClientSettings clientSettings() {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        return new ClientSettings(config.sidecarAddress, config.nodeId, Duration.ofMillis(config.rpcTimeoutMillis));
    }

    enum Fixture {
        STONE("stone", Blocks.STONE),
        GOLD("gold", Blocks.GOLD_BLOCK);

        private final String serializedName;
        private final Block block;

        Fixture(String serializedName, Block block) {
            this.serializedName = serializedName;
            this.block = block;
        }

        String serializedName() {
            return serializedName;
        }

        Block block() {
            return block;
        }

        static Fixture parse(String value) {
            if (value == null) {
                return null;
            }
            return switch (value.toLowerCase(Locale.ROOT)) {
                case "stone" -> STONE;
                case "gold" -> GOLD;
                default -> null;
            };
        }
    }

    private record ClientSettings(String target, String nodeId, Duration timeout) {
        WorldStoreClient open() {
            return new WorldStoreClient(target, nodeId, timeout);
        }

        LoomWorldStoreOperation.Committer committer() {
            return (region, chunkX, chunkZ, epoch, operationId, previousSequence, exactPayload) -> {
                try (WorldStoreClient client = open()) {
                    return client.commitChunk(region, chunkX, chunkZ, epoch, operationId, previousSequence, exactPayload);
                }
            };
        }
    }
}
