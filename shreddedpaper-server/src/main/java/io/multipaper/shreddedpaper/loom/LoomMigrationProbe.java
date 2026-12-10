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
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Explicit two-JVM, stop-the-source checkpoint handoff experiment. */
public final class LoomMigrationProbe {
    private static final Gson GSON = new Gson();
    private static final long PROBE_TIMEOUT_SECONDS = 30L;
    /**
     * Protobuf timestamps keep nanosecond precision while the console command carries
     * milliseconds. Wait past the rounded-up deadline plus this margin before activation so a
     * truncated millisecond can never activate before the coordinator's exact DrainUntil.
     */
    private static final long DRAIN_SAFETY_MARGIN_MILLIS = 50L;
    // Per-Region state: a source awaiting completion, a target's current accepted plan,
    // and a retired source plan retained for stale-write verification. Plans carry their epochs.
    private static final ConcurrentHashMap<String, Prepared> PREPARED = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Accepted> ACCEPTED = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Prepared> RETIRED = new ConcurrentHashMap<>();

    private LoomMigrationProbe() {
    }

    public static CompletableFuture<String> prepare(ServerLevel level, RegionPos region, String target, String sourceAddress) {
        if (!enabled(level, target)) {
            return CompletableFuture.failedFuture(new IllegalStateException("migration probe is disabled or invalid"));
        }
        if (PREPARED.containsKey(key(level, region))) {
            return CompletableFuture.failedFuture(new IllegalStateException("a migration is already prepared for this Region"));
        }
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        RegionControlClient control = control(level);
        CheckpointControlClient checkpoints = checkpoints(level);
        RegionId regionId = regionId(level, region);
        CompletableFuture<String> operation = LoomCheckpointProbe.loadAndHold(level, region, ticket)
                .thenCompose(ignored -> CompletableFuture.supplyAsync(() -> control.acquire(regionId))
                .thenCompose(lease -> LoomCheckpointProbe.scheduleCall(level, region, () -> {
                    ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
                    for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                        for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                            manager.loadPoiChunk(x, z);
                        }
                    }
                    LoomCheckpointFixture.prepare(level, region);
                    armAuthorizer(level, region, control, lease.epoch());
                    LoomRegionCheckpoint.Capture capture = LoomRegionCheckpoint.capture(level, region, lease.epoch());
                    LoomRegionRestore.drain(level);
                    return new Captured(lease, capture);
                })))
                .thenCompose(captured -> CompletableFuture.supplyAsync(() -> {
                    Transfer plan = control.prepareTransfer(regionId, captured.lease().epoch(), target);
                    return new PendingPlan(captured, plan);
                }))
                .thenCompose(pending -> LoomCheckpointProbe.scheduleCall(level, region, () -> {
                    LoomWriteFence.activate(level, region, pending.plan().getEpoch());
                    return pending;
                }))
                .thenCompose(pending -> CompletableFuture.supplyAsync(() -> {
                    Captured captured = pending.captured();
                    Transfer plan = pending.plan();
                    CheckpointMetadata checkpoint = checkpoints.putCheckpoint(regionId, captured.lease().epoch(), target,
                            encodeCheckpoint(captured.capture()));
                    return new Prepared(control, plan, checkpoint, captured.capture(), regionId, sourceAddress);
                }))
                .thenCompose(prepared -> {
                    String marker = UUID.randomUUID().toString();
                    long discardedBefore = LoomWriteFence.discardedWrites();
                    return LoomCheckpointProbe.scheduleCall(level, region,
                                    () -> LoomCheckpointProbe.injectCaptureWrite(level, captureFor(prepared), marker,
                                            prepared.plan().getEpoch()))
                            .thenCompose(injected -> {
                                injected.gate().release();
                                LoomWriteFence.CommitOutcome outcome = injected.gate()
                                        .awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                                if (outcome != LoomWriteFence.CommitOutcome.STALE_DISCARDED) {
                                    throw new IllegalStateException("old source write ended with " + outcome
                                            + " instead of STALE_DISCARDED");
                                }
                                return LoomCheckpointProbe.scheduleCall(level, region, () -> {
                                    LoomCheckpointProbe.verifyProbeMarker(level, injected.chunkX(), injected.chunkZ(),
                                            injected.marker(), false);
                                    Prepared previous = PREPARED.putIfAbsent(key(level, region), prepared);
                                    if (previous != null) {
                                        throw new IllegalStateException("a migration is already prepared for this Region");
                                    }
                                    retireAcceptedForNewPrepare(level, region);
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
                                    result.put("stale_outcome", outcome.name());
                                    result.put("stale_marker_absent", true);
                                    result.put("stale_writes_discarded", LoomWriteFence.discardedWrites() - discardedBefore);
                                    return "LOOM_MIGRATION_PREPARED " + GSON.toJson(result);
                                });
                            });
                });
        return cleanup(operation, level, region, ticket, control, checkpoints, false);
    }

    public static CompletableFuture<String> accept(ServerLevel level, RegionPos region, String source,
                                                    String sourceAddress, String checkpointId, long epoch, long drainUntilMs) {
        if (!enabled(level, source) || epoch <= 1 || drainUntilMs <= 0 || checkpointId == null || checkpointId.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("invalid migration accept request"));
        }
        if (PREPARED.containsKey(key(level, region))) {
            return CompletableFuture.failedFuture(new IllegalStateException("cannot accept while this node has a prepared source migration"));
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
                .thenCompose(joined -> {
                    Transfer joinedPlan = requireJoinedPlan(plan, joined, source, target, regionId, epoch);
                    long joinedDrainUntilMs = drainUntilMillis(joinedPlan);
                    return CompletableFuture.supplyAsync(() -> checkpoints.getCheckpoint(checkpointId, source,
                                    sourceAddress, regionId, joinedPlan.getEpoch() - 1))
                            .thenCompose(payload -> waitUntil(joinedDrainUntilMs)
                                    .thenApply(ignored -> {
                                        Transfer activatedPlan = requireActivatedPlan(joinedPlan,
                                                control.activateTransfer(joinedPlan));
                                        // Fail closed from the moment the shared authority activates this
                                        // target. Cleanup may close the client but never removes the
                                        // authorizer, so later writes fail instead of reverting to local-only.
                                        armAuthorizer(level, region, control, activatedPlan.getEpoch());
                                        // A restore can outlive the short authority lease. Keep the
                                        // activated target lease alive for the whole restore; any failed
                                        // renewal aborts this accept instead of masking an outage.
                                        TargetLeaseKeeper keeper = new TargetLeaseKeeper(control, regionId,
                                                activatedPlan.getEpoch(), leaseDurationMillis());
                                        return new AcceptedPayload(payload, activatedPlan, keeper);
                                    }));
                })
                .thenCompose(accepted -> {
                    CompletableFuture<String> work;
                    try {
                        work = LoomCheckpointProbe.scheduleCall(level, region, () -> {
                                // Register and activate before decoding or restoring the checkpoint so
                                // any failure after activation leaves the Region failing closed. Cleanup
                                // may close the client but never removes the registered authorizer.
                                armAuthorizer(level, region, control, accepted.plan().getEpoch());
                                accepted.leaseKeeper().requireHealthy();
                                LoomRegionCheckpoint.Capture capture =
                                        readCheckpoint(accepted.payload().getPayload().toByteArray());
                                LoomRegionRestore.Result restored = LoomRegionRestore.restore(level, region, capture,
                                        ticket, accepted.plan().getEpoch(), null);
                                if (restored.epoch() != accepted.plan().getEpoch()) {
                                    throw new IllegalStateException("restored epoch does not match the authority plan");
                                }
                                LoomRegionCheckpoint.verifyRestored(level, region, capture);
                                LoomCheckpointFixture.fromCapture(region, capture).verify(level);
                                return new RestoredRegion(capture, restored);
                            })
                            .thenCompose(restored -> {
                                // scheduleCall completes off the Region scheduler, so the keeper is
                                // stopped and the final lease renewal happens without the Region lock.
                                accepted.leaseKeeper().close();
                                accepted.leaseKeeper().requireHealthy();
                                renewTargetLease(control, regionId, accepted.plan().getEpoch());
                                return LoomCheckpointProbe.scheduleCall(level, region, () -> {
                                    probeTargetCommit(level, restored.capture(), restored.result().epoch());
                                    Map<String, Object> result = new LinkedHashMap<>();
                                    result.put("world", regionId.world());
                                    result.put("region_x", region.x);
                                    result.put("region_z", region.z);
                                    result.put("chunks", restored.result().loadedChunks());
                                    result.put("epoch", restored.result().epoch());
                                    result.put("fixture_verified", true);
                                    result.put("commit_outcome", LoomWriteFence.CommitOutcome.COMMITTED.name());
                                    result.put("commit_marker_present", true);
                                    return "LOOM_MIGRATION_RESTORED " + GSON.toJson(result);
                                });
                            })
                            .thenApply(result -> {
                                // Phase two also completes off the Region scheduler, so these
                                // authority RPCs never run while the Region lock is held.
                                control.authorizeWrite(regionId, accepted.plan().getEpoch());
                                checkpoints.confirmRestored(accepted.payload().getMetadata(), sourceAddress);
                                Accepted previous = ACCEPTED.put(key(level, region), new Accepted(control, accepted.plan()));
                                if (previous != null) {
                                    closeQuietly(previous.control());
                                }
                                return result;
                            });
                    } catch (Throwable throwable) {
                        try {
                            accepted.leaseKeeper().close();
                        } catch (Throwable closeError) {
                            throwable.addSuppressed(closeError);
                        }
                        return CompletableFuture.<String>failedFuture(throwable);
                    }
                    return work.handle((result, error) -> {
                        Throwable closeError = null;
                        try {
                            accepted.leaseKeeper().close();
                        } catch (Throwable throwable) {
                            closeError = throwable;
                        }
                        if (error != null) {
                            if (closeError != null) {
                                error.addSuppressed(closeError);
                            }
                            throw new CompletionException(error);
                        }
                        if (closeError != null) {
                            throw new CompletionException(closeError);
                        }
                        return result;
                    });
                });
        return cleanup(operation, level, region, ticket, control, checkpoints, true);
    }

    public static CompletableFuture<String> authorize(ServerLevel level, RegionPos region, long epoch) {
        Prepared prepared = PREPARED.get(key(level, region));
        RegionControlClient control = prepared != null ? prepared.control()
                : acceptedControl(key(level, region));
        if (control == null || epoch <= 0) {
            return CompletableFuture.failedFuture(new IllegalStateException("no active migration client for this Region"));
        }
        RegionControlClient client = control;
        RegionId id = regionId(level, region);
        return CompletableFuture.supplyAsync(() -> {
            Lease lease = client.authorizeWrite(id, epoch);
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
                // RegionProxy enforces the persisted restore receipt atomically before it
                // forwards CompleteTransfer to the shared authority.
                Lease lease = prepared.control().completeTransfer(prepared.plan(), prepared.checkpoint().getId());
                if (lease.epoch() != prepared.plan().getEpoch() || !lease.owner().equals(prepared.plan().getTarget())
                        || lease.state() != Lease.State.LEADER) {
                    throw new IllegalStateException("completion did not preserve the target leader lease");
                }
                PREPARED.remove(key(level, region), prepared);
                // Keep the source client and its Region-scoped authorizer registered. The source
                // is no longer the leader, so any late write receives FAILED_PRECONDITION and is
                // discarded as stale instead of silently becoming a local-only write.
                Prepared previousRetired = RETIRED.put(key(level, region), prepared);
                if (previousRetired != null && previousRetired != prepared) {
                    closeQuietly(previousRetired.control());
                }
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

    /**
     * Console probe for a coordinator outage. The Region must still have a registered
     * shared-authority authorizer and a positive local epoch. A real current-epoch Moonrise
     * write must fail with AUTHORIZATION_FAILED, must not increase the stale metric, and must
     * not leak its marker to disk.
     */
    public static CompletableFuture<String> probeCommitFailure(ServerLevel level, RegionPos region) {
        return probeCommitFailure(level, region, 0);
    }

    /**
     * Uses the current epoch, or an explicitly supplied positive queued-write epoch after an
     * ownership fence has closed. The latter models a write queued before the outage; it must
     * still reach Moonrise and fail closed rather than being rejected only by this probe's entry.
     */
    public static CompletableFuture<String> probeCommitFailure(ServerLevel level, RegionPos region, long queuedEpoch) {
        if (!ShreddedPaperConfiguration.get().loom.migrationProbeEnabled) {
            return CompletableFuture.failedFuture(new IllegalStateException("migration probe is disabled"));
        }
        if (!level.players().isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("commit probe requires no online players"));
        }
        if (queuedEpoch < 0) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("queued epoch must be positive or zero"));
        }
        if (queuedEpoch == 0 && !LoomWriteFence.hasSharedAuthorizer(
                WorldUtil.getWorldName(level), region.x, region.z)) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Region has no registered shared-authority authorizer; accept or prepare a migration first"));
        }
        return LoomCheckpointProbe.scheduleCall(level, region, () -> {
            ChunkOnDisk chunk = firstChunkOnDisk(level, region);
            int chunkX = chunk.chunkX();
            int chunkZ = chunk.chunkZ();
            long epoch = queuedEpoch > 0 ? queuedEpoch : LoomWriteFence.capture(level, chunkX, chunkZ);
            if (epoch <= 0) {
                throw new IllegalStateException("Region has no positive local epoch");
            }
            CompoundTag chunkData = chunk.data();
            String marker = UUID.randomUUID().toString();
            long staleBefore = LoomWriteFence.discardedWrites();
            long authorizationFailuresBefore = LoomWriteFence.authorizationFailures();
            LoomCheckpointProbe.InjectedWrite injected = LoomCheckpointProbe.injectWrite(
                    level, chunkX, chunkZ, chunkData, epoch, marker);
            injected.gate().release();
            LoomWriteFence.CommitOutcome outcome = injected.gate()
                    .awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (outcome != LoomWriteFence.CommitOutcome.AUTHORIZATION_FAILED) {
                throw new IllegalStateException("expected AUTHORIZATION_FAILED during the coordinator outage, got " + outcome);
            }
            long staleAfter = LoomWriteFence.discardedWrites();
            if (staleAfter != staleBefore) {
                throw new IllegalStateException("authorization failure incorrectly increased the stale discard metric");
            }
            LoomCheckpointProbe.verifyProbeMarker(level, chunkX, chunkZ, marker, false);
            LoomWriteFence.AuthorizationFailure failure = injected.gate().authorizationFailure();
            if (failure == null) {
                throw new IllegalStateException("authorization failure did not record its status");
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("world", WorldUtil.getWorldName(level));
            result.put("region_x", region.x);
            result.put("region_z", region.z);
            result.put("chunk_x", chunkX);
            result.put("chunk_z", chunkZ);
            result.put("epoch", epoch);
            result.put("commit_outcome", outcome.name());
            result.put("stale_metric_unchanged", true);
            result.put("marker_absent", true);
            result.put("authorization_failures", LoomWriteFence.authorizationFailures() - authorizationFailuresBefore);
            result.put("authorization_status", failure.status());
            result.put("authorization_detail", failure.detail());
            result.put("authorization_lease_expired", failure.leaseExpired());
            return "LOOM_MIGRATION_COMMIT_PROBE " + GSON.toJson(result);
        });
    }

    /**
     * Console probe for the real stale-write fence. A marked Moonrise write carrying the
     * current local epoch must reach the storage commit boundary, be rejected by the shared
     * authority as a stale epoch, and leave no marker on disk. This is deliberately separate
     * from the coordinator-outage AUTHORIZATION_FAILED probe.
     */
    public static CompletableFuture<String> probeStaleCommit(ServerLevel level, RegionPos region) {
        if (!ShreddedPaperConfiguration.get().loom.migrationProbeEnabled) {
            return CompletableFuture.failedFuture(new IllegalStateException("migration probe is disabled"));
        }
        if (!level.players().isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("stale commit probe requires no online players"));
        }
        if (!LoomWriteFence.hasAuthorizer(level, region)) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Region has no registered shared-authority authorizer; prepare or accept a migration first"));
        }
        String key = key(level, region);
        Prepared prepared = PREPARED.get(key);
        if (prepared == null) {
            prepared = RETIRED.get(key);
        }
        if (prepared == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("no prepared or retired checkpoint capture for this Region"));
        }
        LoomRegionCheckpoint.Capture capture = prepared.capture();
        return LoomCheckpointProbe.scheduleCall(level, region, () -> {
            long epoch = LoomWriteFence.capture(level, region.getLowerChunkX(), region.getLowerChunkZ());
            if (epoch <= capture.epoch()) {
                throw new IllegalStateException("local epoch " + epoch + " did not advance beyond retired checkpoint epoch " + capture.epoch());
            }
            LoomRegionRestore.drain(level);
            String marker = UUID.randomUUID().toString();
            long staleBefore = LoomWriteFence.discardedWrites();
            LoomCheckpointProbe.InjectedWrite injected = LoomCheckpointProbe.injectCaptureWrite(level, capture, marker, epoch);
            injected.gate().release();
            LoomWriteFence.CommitOutcome outcome = injected.gate()
                    .awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (outcome != LoomWriteFence.CommitOutcome.STALE_DISCARDED) {
                throw new IllegalStateException("expected STALE_DISCARDED at the real stale fence, got " + outcome);
            }
            long discarded = LoomWriteFence.discardedWrites() - staleBefore;
            if (discarded < 1) {
                throw new IllegalStateException("stale write rejection did not increment the discard metric");
            }
            long currentEpoch = LoomWriteFence.capture(level, injected.chunkX(), injected.chunkZ());
            if (currentEpoch != epoch) {
                throw new IllegalStateException("local epoch changed from " + epoch + " to " + currentEpoch
                        + " during the stale commit probe");
            }
            LoomCheckpointProbe.verifyProbeMarker(level, injected.chunkX(), injected.chunkZ(), marker, false);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("world", WorldUtil.getWorldName(level));
            result.put("region_x", region.x);
            result.put("region_z", region.z);
            result.put("chunk_x", injected.chunkX());
            result.put("chunk_z", injected.chunkZ());
            result.put("epoch", epoch);
            result.put("commit_outcome", outcome.name());
            result.put("marker_absent", true);
            result.put("stale_writes_discarded", discarded);
            return "LOOM_MIGRATION_STALE_PROBE " + GSON.toJson(result);
        });
    }

    private static LoomCheckpointProbe.InjectedWrite probeTargetCommit(ServerLevel level, LoomRegionCheckpoint.Capture capture,
                                                                      long epoch) {
        String marker = UUID.randomUUID().toString();
        LoomCheckpointProbe.InjectedWrite injected = LoomCheckpointProbe.injectCaptureWrite(level, capture, marker,
                epoch);
        injected.gate().release();
        LoomWriteFence.CommitOutcome outcome = injected.gate().awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (outcome != LoomWriteFence.CommitOutcome.COMMITTED) {
            throw new IllegalStateException("restored target write ended with " + outcome + " instead of COMMITTED");
        }
        LoomCheckpointProbe.verifyProbeMarker(level, injected.chunkX(), injected.chunkZ(), marker, true);
        return injected;
    }

    private static ChunkOnDisk firstChunkOnDisk(ServerLevel level, RegionPos region) {
        LoomRegionRestore.drain(level);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                CompoundTag data = LoomCheckpointProbe.readChunkFromDisk(level, x, z);
                if (data != null) {
                    return new ChunkOnDisk(x, z, data);
                }
            }
        }
        throw new IllegalStateException("no chunk data on disk for the commit probe in Region " + region);
    }

    private record ChunkOnDisk(int chunkX, int chunkZ, CompoundTag data) {
    }

    private static Transfer requireJoinedPlan(Transfer requested, Transfer joined, String source, String target,
                                              RegionId regionId, long epoch) {
        if (joined == null) {
            throw new IllegalStateException("joinTransfer returned no transfer plan");
        }
        if (joined.getFormatVersion() != requested.getFormatVersion()
                || joined.getEpoch() != epoch
                || !joined.getSource().equals(source)
                || !joined.getTarget().equals(target)
                || joined.getActivated()
                || !joined.hasAuthority()
                || !joined.getAuthority().hasDrainUntil()
                || !joined.getAuthority().getRegion().equals(regionId.toProto())) {
            throw new IllegalStateException("joinTransfer changed the Region authority plan");
        }
        if (drainUntilMillis(joined) <= 0) {
            throw new IllegalStateException("joinTransfer returned an invalid drain deadline");
        }
        return joined;
    }

    private static Transfer requireActivatedPlan(Transfer joined, Transfer activated) {
        if (activated == null
                || activated.getFormatVersion() != joined.getFormatVersion()
                || activated.getEpoch() != joined.getEpoch()
                || !activated.getSource().equals(joined.getSource())
                || !activated.getTarget().equals(joined.getTarget())
                || !activated.getActivated()
                || !activated.hasAuthority()
                || !activated.getAuthority().hasDrainUntil()
                || !activated.getAuthority().getRegion().equals(joined.getAuthority().getRegion())) {
            throw new IllegalStateException("activateTransfer changed the Region authority plan");
        }
        return activated;
    }

    /** Rounded up so the exact nanosecond DrainUntil is never earlier than the millisecond view. */
    private static long drainUntilMillis(Transfer plan) {
        com.google.protobuf.Timestamp drainUntil = plan.getAuthority().getDrainUntil();
        long seconds = drainUntil.getSeconds();
        long nanos = drainUntil.getNanos();
        if (seconds < 0 || nanos < 0 || nanos >= 1_000_000_000L) {
            return 0;
        }
        try {
            return Math.addExact(Math.multiplyExact(seconds, 1000L), (nanos + 999_999L) / 1_000_000L);
        } catch (ArithmeticException exception) {
            return Long.MAX_VALUE;
        }
    }

    private static CompletableFuture<String> cleanup(CompletableFuture<String> operation, ServerLevel level, RegionPos region,
                                                      long ticket, RegionControlClient control,
                                                      CheckpointControlClient checkpoints, boolean accepted) {
        return operation.handle((result, error) -> LoomCheckpointProbe.release(level, region, ticket)
                .handle((ignored, cleanupError) -> {
                    if (error != null || (accepted && result == null)) {
                        String regionKey = key(level, region);
                        Prepared prepared = PREPARED.get(regionKey);
                        if (prepared != null && prepared.control() == control) {
                            PREPARED.remove(regionKey, prepared);
                        }
                        Accepted acceptedState = ACCEPTED.get(regionKey);
                        if (acceptedState != null && acceptedState.control() == control) {
                            ACCEPTED.remove(regionKey, acceptedState);
                        }
                        closeQuietly(control);
                        restoreAuthorizerRegistration(level, region);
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

    private static void restoreAuthorizerRegistration(ServerLevel level, RegionPos region) {
        Prepared prepared = PREPARED.get(key(level, region));
        if (prepared != null) {
            registerAuthorizer(level, region, prepared.control());
            return;
        }
        Accepted accepted = ACCEPTED.get(key(level, region));
        if (accepted != null) {
            registerAuthorizer(level, region, accepted.control());
            return;
        }
        // Fail closed: never downgrade a Region that already reached a migration authorizer
        // back to local-only writes. The client may have been closed by cleanup, in which case
        // later writes fail as non-stale authorization failures instead of silently committing.
        // Ordinary Regions that never registered an authorizer are unaffected.
    }

    private static void armAuthorizer(ServerLevel level, RegionPos region, RegionControlClient control, long epoch) {
        RegionId id = prepareAuthorizerRegistration(level, region, control);
        LoomWriteFence.armRegion(WorldUtil.getWorldName(level), region.x, region.z, epoch,
                (world, chunkX, chunkZ, writeEpoch) -> control.authorizeWrite(id, writeEpoch));
    }

    private static void registerAuthorizer(ServerLevel level, RegionPos region, RegionControlClient control) {
        RegionId id = prepareAuthorizerRegistration(level, region, control);
        LoomWriteFence.registerAuthorizer(level, region,
                (world, chunkX, chunkZ, epoch) -> control.authorizeWrite(id, epoch));
    }

    private static RegionId prepareAuthorizerRegistration(ServerLevel level, RegionPos region,
                                                           RegionControlClient control) {
        Prepared retired = RETIRED.remove(key(level, region));
        if (retired != null && retired.control() != control) {
            closeQuietly(retired.control());
        }
        return regionId(level, region);
    }

    private static RegionId regionId(ServerLevel level, RegionPos region) {
        return new RegionId(WorldUtil.getWorldName(level), region.x, region.z);
    }

    private static String key(ServerLevel level, RegionPos region) {
        return WorldUtil.getWorldName(level) + ":" + region.x + ":" + region.z;
    }

    private static byte[] encodeCheckpoint(LoomRegionCheckpoint.Capture capture) {
        try {
            return LoomRegionCheckpoint.encode(capture);
        } catch (IOException exception) {
            throw new CompletionException(exception);
        }
    }

    private static LoomRegionCheckpoint.Capture readCheckpoint(byte[] payload) {
        try {
            return LoomRegionCheckpoint.read(payload);
        } catch (IOException exception) {
            throw new CompletionException(exception);
        }
    }

    private static LoomRegionCheckpoint.Capture captureFor(Prepared prepared) {
        return prepared.capture();
    }

    private static CompletableFuture<Void> waitUntil(long drainUntilMs) {
        long deadlineMillis;
        try {
            deadlineMillis = Math.addExact(drainUntilMs, DRAIN_SAFETY_MARGIN_MILLIS);
        } catch (ArithmeticException exception) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("drain deadline is outside the allowed window"));
        }
        long delay = Math.max(0, deadlineMillis - System.currentTimeMillis());
        if (delay > TimeUnit.MINUTES.toMillis(6)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("drain deadline is outside the allowed window"));
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay);
        return CompletableFuture.runAsync(() -> {
            try {
                // A later wall clock must also clear the rounded-up deadline even if the
                // monotonic wait finished first, so activation cannot precede the coordinator's
                // exact DrainUntil timestamp.
                while (System.nanoTime() < deadlineNanos || System.currentTimeMillis() < deadlineMillis) {
                    long remaining = deadlineNanos - System.nanoTime();
                    long sleepNanos = remaining > 0
                            ? Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(25))
                            : TimeUnit.MILLISECONDS.toNanos(5);
                    TimeUnit.NANOSECONDS.sleep(sleepNanos);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new CompletionException(exception);
            }
        });
    }

    private static long leaseDurationMillis() {
        return ShreddedPaperConfiguration.get().loom.leaseDurationMillis;
    }

    private static void renewTargetLease(RegionControlClient control, RegionId regionId, long epoch) {
        Lease lease = control.renew(regionId, epoch);
        String target = ShreddedPaperConfiguration.get().loom.nodeId;
        if (lease.epoch() != epoch || !lease.owner().equals(target) || lease.state() != Lease.State.LEADER
                || !lease.expiresAt().isAfter(Instant.now())) {
            throw new IllegalStateException("target lease renewal did not preserve the activated leadership");
        }
    }

    /**
     * Renews the activated target lease while a potentially long restore runs. The keeper never
     * outlives the accept operation, so the later coordinator-outage probe cannot be masked by a
     * renewal after shutdown. A failed renewal stops the keeper and fails the accept closed.
     */
    private static final class TargetLeaseKeeper implements AutoCloseable {
        private static final long MAX_JOIN_MILLIS = 5_000L;

        private final RegionControlClient control;
        private final RegionId regionId;
        private final long epoch;
        private final long intervalMillis;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;
        private volatile boolean running = true;

        private TargetLeaseKeeper(RegionControlClient control, RegionId regionId, long epoch, long leaseDurationMillis) {
            this.control = control;
            this.regionId = regionId;
            this.epoch = epoch;
            this.intervalMillis = Math.max(1_000L, leaseDurationMillis / 3L);
            renewTargetLease(control, regionId, epoch);
            this.thread = new Thread(this::renewLoop, "LoomTargetLeaseKeeper-" + regionId.world() + "-"
                    + regionId.x() + "-" + regionId.z());
            this.thread.setDaemon(true);
            this.thread.start();
        }

        private void renewLoop() {
            while (this.running) {
                try {
                    Thread.sleep(this.intervalMillis);
                } catch (InterruptedException exception) {
                    if (!this.running) {
                        return;
                    }
                    Thread.currentThread().interrupt();
                    this.failure.compareAndSet(null, exception);
                    return;
                }
                if (!this.running) {
                    return;
                }
                try {
                    renewTargetLease(this.control, this.regionId, this.epoch);
                } catch (Throwable throwable) {
                    this.failure.compareAndSet(null, throwable);
                    return;
                }
            }
        }

        private void requireHealthy() {
            Throwable throwable = this.failure.get();
            if (throwable != null) {
                throw new IllegalStateException("target lease renewal failed; refusing to continue the restore", throwable);
            }
        }

        @Override
        public void close() {
            synchronized (this) {
                this.running = false;
            }
            this.thread.interrupt();
            try {
                this.thread.join(MAX_JOIN_MILLIS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while stopping the target lease keeper", exception);
            }
            if (this.thread.isAlive()) {
                throw new IllegalStateException("target lease keeper did not stop before the cleanup timeout");
            }
        }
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
        ACCEPTED.values().forEach(accepted -> closeQuietly(accepted.control()));
        ACCEPTED.clear();
        RETIRED.values().forEach(prepared -> closeQuietly(prepared.control()));
        RETIRED.clear();
        LoomWriteFence.clear();
    }

    private record Accepted(RegionControlClient control, Transfer plan) {
    }

    private static RegionControlClient acceptedControl(String key) {
        Accepted accepted = ACCEPTED.get(key);
        return accepted == null ? null : accepted.control();
    }

    private static void retireAcceptedForNewPrepare(ServerLevel level, RegionPos region) {
        Accepted previous = ACCEPTED.remove(key(level, region));
        if (previous != null) {
            closeQuietly(previous.control());
        }
    }

    private record PendingPlan(Captured captured, Transfer plan) {
    }

    private record Captured(Lease lease, LoomRegionCheckpoint.Capture capture) {
    }

    private record Prepared(RegionControlClient control, Transfer plan, CheckpointMetadata checkpoint,
                            LoomRegionCheckpoint.Capture capture, RegionId region, String sourceAddress) {
    }

    private record AcceptedPayload(CheckpointPayload payload, Transfer plan, TargetLeaseKeeper leaseKeeper) {
    }

    private record RestoredRegion(LoomRegionCheckpoint.Capture capture, LoomRegionRestore.Result result) {
    }
}
