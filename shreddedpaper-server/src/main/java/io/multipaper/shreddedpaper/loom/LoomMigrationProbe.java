package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import com.google.gson.Gson;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.CheckpointControlClient;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.v1.AuthorityTransfer;
import mc.weavery.loom.region.v1.CheckpointMetadata;
import mc.weavery.loom.region.v1.CheckpointPayload;
import mc.weavery.loom.region.v1.Transfer;
import net.minecraft.server.level.ServerLevel;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** Explicit two-JVM, stop-the-source checkpoint handoff experiment. */
public final class LoomMigrationProbe {
    private static final Gson GSON = new Gson();
    private static final ConcurrentHashMap<String, Prepared> PREPARED = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, RegionControlClient> ACCEPTED = new ConcurrentHashMap<>();

    private LoomMigrationProbe() {
    }

    public static CompletableFuture<String> prepare(ServerLevel level, RegionPos region, String target, String sourceAddress) {
        if (!enabled(level, target)) {
            return CompletableFuture.failedFuture(new IllegalStateException("migration probe is disabled or invalid"));
        }
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        RegionControlClient control = control(level);
        CheckpointControlClient checkpoints = checkpoints(level);
        RegionId regionId = regionId(level, region);
        CompletableFuture<String> operation = LoomCheckpointProbe.loadAndHold(level, region, ticket)
                .thenCompose(ignored -> CompletableFuture.supplyAsync(() -> control.acquire(regionId)))
                .thenCompose(lease -> LoomCheckpointProbe.scheduleCall(level, region, () -> {
                    ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
                    for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                        for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                            manager.loadPoiChunk(x, z);
                        }
                    }
                    LoomCheckpointFixture.prepare(level, region);
                    LoomWriteFence.activate(level, region, lease.epoch());
                    configureAuthorizer(level, control);
                    LoomRegionCheckpoint.Capture capture = LoomRegionCheckpoint.capture(level, region, lease.epoch());
                    LoomRegionRestore.drain(level);
                    return new Captured(lease, capture);
                }))
                .thenCompose(captured -> CompletableFuture.supplyAsync(() -> {
                    Transfer plan = control.prepareTransfer(regionId, captured.lease().epoch(), target);
                    CheckpointMetadata checkpoint = checkpoints.putCheckpoint(regionId, captured.lease().epoch(), target,
                            LoomRegionCheckpoint.encode(captured.capture()));
                    return new Prepared(control, plan, checkpoint, captured.capture(), regionId, sourceAddress);
                }))
                .thenCompose(prepared -> {
                    long before = LoomWriteFence.discardedWrites();
                    return LoomCheckpointProbe.injectStaleWrite(level, captureFor(prepared)).thenApply(gate -> {
                        LoomWriteFence.releaseProbeGate();
                        if (LoomWriteFence.discardedWrites() <= before) {
                            throw new IllegalStateException("old source write was not rejected by shared authority");
                        }
                        Prepared previous = PREPARED.putIfAbsent(key(level, region), prepared);
                        if (previous != null) {
                            throw new IllegalStateException("a migration is already prepared for this Region");
                        }
                        Map<String, Object> result = new LinkedHashMap<>();
                        result.put("checkpoint_id", prepared.checkpoint().getId());
                        result.put("source_node_id", prepared.plan().getSource());
                        result.put("target_node_id", prepared.plan().getTarget());
                        result.put("source_address", prepared.sourceAddress());
                        result.put("world", regionId.world());
                        result.put("region_x", region.x);
                        result.put("region_z", region.z);
                        result.put("epoch", prepared.plan().getEpoch());
                        result.put("drain_until_ms", prepared.plan().getAuthority().getDrainUntil().getSeconds() * 1000
                                + prepared.plan().getAuthority().getDrainUntil().getNanos() / 1_000_000);
                        result.put("stale_writes_discarded", LoomWriteFence.discardedWrites() - before);
                        return "LOOM_MIGRATION_PREPARED " + GSON.toJson(result);
                    });
                });
        return cleanup(operation, level, region, ticket, control, checkpoints, false);
    }

    public static CompletableFuture<String> accept(ServerLevel level, RegionPos region, String source,
                                                    String sourceAddress, String checkpointId, long epoch, long drainUntilMs) {
        if (!enabled(level, source) || epoch <= 1 || drainUntilMs <= 0 || checkpointId == null || checkpointId.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("invalid migration accept request"));
        }
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        RegionControlClient control = control(level);
        CheckpointControlClient checkpoints = checkpoints(level);
        RegionId regionId = regionId(level, region);
        String target = ShreddedPaperConfiguration.get().loom.nodeId;
        AuthorityTransfer authority = AuthorityTransfer.newBuilder().setRegion(regionId.toProto())
                .setDrainUntil(com.google.protobuf.Timestamp.newBuilder().setSeconds(drainUntilMs / 1000)
                        .setNanos((int) (drainUntilMs % 1000) * 1_000_000).build())
                .build();
        Transfer plan = Transfer.newBuilder().setFormatVersion(1).setEpoch(epoch).setSource(source).setTarget(target)
                .setAuthority(authority).build();
        CompletableFuture<String> operation = CompletableFuture.supplyAsync(() -> control.joinTransfer(plan))
                .thenCompose(joined -> CompletableFuture.supplyAsync(() -> checkpoints.getCheckpoint(checkpointId, source, sourceAddress, regionId, epoch - 1)))
                .thenCompose(payload -> waitUntil(drainUntilMs).thenApply(ignored -> new AcceptedPayload(payload, control.activateTransfer(plan))))
                .thenCompose(accepted -> {
                    configureAuthorizer(level, control);
                    return LoomCheckpointProbe.loadAndHold(level, region, ticket)
                            .thenCompose(ignored -> LoomCheckpointProbe.scheduleCall(level, region, () -> {
                                LoomRegionCheckpoint.Capture capture = LoomRegionCheckpoint.read(accepted.payload().getPayload().toByteArray());
                                LoomRegionRestore.Result restored = LoomRegionRestore.restore(level, region, capture, ticket);
                                if (restored.epoch() != accepted.plan().getEpoch()) {
                                    throw new IllegalStateException("restored epoch does not match the authority plan");
                                }
                                LoomRegionCheckpoint.verifyRestored(level, region, capture);
                                LoomCheckpointFixture.fromCapture(region, capture).verify(level);
                                Map<String, Object> result = new LinkedHashMap<>();
                                result.put("world", regionId.world());
                                result.put("region_x", region.x);
                                result.put("region_z", region.z);
                                result.put("chunks", restored.loadedChunks());
                                result.put("epoch", restored.epoch());
                                result.put("fixture_verified", true);
                                return "LOOM_MIGRATION_RESTORED " + GSON.toJson(result);
                            })).thenApply(result -> {
                                control.authorizeWrite(regionId, accepted.plan().getEpoch());
                                ACCEPTED.put(key(level, region), control);
                                return result;
                            });
                });
        return cleanup(operation, level, region, ticket, control, checkpoints, true);
    }

    public static CompletableFuture<String> authorize(ServerLevel level, RegionPos region, long epoch) {
        RegionControlClient control = PREPARED.get(key(level, region));
        if (control == null) {
            control = ACCEPTED.get(key(level, region));
        }
        if (control == null || epoch <= 0) {
            return CompletableFuture.failedFuture(new IllegalStateException("no active migration client for this Region"));
        }
        RegionId id = regionId(level, region);
        return CompletableFuture.supplyAsync(() -> {
            Lease lease = control.authorizeWrite(id, epoch);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("world", id.world());
            result.put("region_x", region.x);
            result.put("region_z", region.z);
            result.put("epoch", lease.epoch());
            result.put("owner", lease.owner());
            return "LOOM_MIGRATION_AUTHORIZED " + GSON.toJson(result);
        });
    }

    public static CompletableFuture<String> complete(ServerLevel level, RegionPos region) {
        Prepared prepared = PREPARED.get(key(level, region));
        if (prepared == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("no prepared migration for this Region"));
        }
        return CompletableFuture.supplyAsync(() -> {
            try {
                Lease lease = prepared.control().completeTransfer(prepared.plan());
                if (lease.epoch() != prepared.plan().getEpoch() || !lease.owner().equals(prepared.plan().getTarget())
                        || lease.state() != Lease.State.LEADER) {
                    throw new IllegalStateException("completion did not preserve the target leader lease");
                }
                PREPARED.remove(key(level, region), prepared);
                prepared.control().close();
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("world", prepared.region().world());
                result.put("region_x", region.x);
                result.put("region_z", region.z);
                result.put("epoch", lease.epoch());
                result.put("owner", lease.owner());
                return "LOOM_MIGRATION_COMPLETE " + GSON.toJson(result);
            } catch (Throwable throwable) {
                throw new CompletionException(throwable);
            }
        });
    }

    private static CompletableFuture<String> cleanup(CompletableFuture<String> operation, ServerLevel level, RegionPos region,
                                                      long ticket, RegionControlClient control,
                                                      CheckpointControlClient checkpoints, boolean accepted) {
        return operation.handle((result, error) -> LoomCheckpointProbe.release(level, region, ticket)
                .handle((ignored, cleanupError) -> {
                    if (error != null || (accepted && result == null)) {
                        closeQuietly(control);
                    }
                    closeQuietly(checkpoints);
                    if (error != null) {
                        if (cleanupError != null) {
                            error.addSuppressed(cleanupError);
                        }
                        throw new CompletionException(error);
                    }
                    if (cleanupError != null) {
                        throw new CompletionException(cleanupError);
                    }
                    return result;
                })).thenCompose(future -> future);
    }

    private static boolean enabled(ServerLevel level, String otherNode) {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        return config.migrationProbeEnabled && !config.nodeId.isBlank() && !otherNode.isBlank()
                && !config.nodeId.equals(otherNode) && level.players().isEmpty();
    }

    private static RegionControlClient control(ServerLevel level) {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        return new RegionControlClient(config.sidecarAddress, config.nodeId,
                Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis));
    }

    private static CheckpointControlClient checkpoints(ServerLevel level) {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        return new CheckpointControlClient(config.sidecarAddress, config.nodeId, Duration.ofMillis(config.rpcTimeoutMillis));
    }

    private static void configureAuthorizer(ServerLevel level, RegionControlClient control) {
        LoomWriteFence.configureCommitAuthorizer((world, chunkX, chunkZ, epoch) -> {
            RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
            control.authorizeWrite(new RegionId(world, region.x, region.z), epoch);
        });
    }

    private static RegionId regionId(ServerLevel level, RegionPos region) {
        return new RegionId(WorldUtil.getWorldName(level), region.x, region.z);
    }

    private static String key(ServerLevel level, RegionPos region) {
        return WorldUtil.getWorldName(level) + ":" + region.x + ":" + region.z;
    }

    private static LoomRegionCheckpoint.Capture captureFor(Prepared prepared) {
        return prepared.capture();
    }

    private static CompletableFuture<Void> waitUntil(long drainUntilMs) {
        long delay = Math.max(0, drainUntilMs - System.currentTimeMillis());
        if (delay > TimeUnit.MINUTES.toMillis(6)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("drain deadline is outside the allowed window"));
        }
        return CompletableFuture.runAsync(() -> {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new CompletionException(exception);
            }
        });
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ignored) {
            // The operation result is more useful than a cleanup exception.
        }
    }

    public static void close() {
        PREPARED.values().forEach(prepared -> closeQuietly(prepared.control()));
        PREPARED.clear();
        ACCEPTED.values().forEach(LoomMigrationProbe::closeQuietly);
        ACCEPTED.clear();
        LoomWriteFence.clear();
    }

    private record Captured(Lease lease, LoomRegionCheckpoint.Capture capture) {
    }

    private record Prepared(RegionControlClient control, Transfer plan, CheckpointMetadata checkpoint,
                            LoomRegionCheckpoint.Capture capture, RegionId region, String sourceAddress) {
    }

    private record AcceptedPayload(CheckpointPayload payload, Transfer plan) {
    }
}
