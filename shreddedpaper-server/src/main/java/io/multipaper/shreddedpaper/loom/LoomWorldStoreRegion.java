package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.io.ChunkSystemRegionFileStorage;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Full-Region WorldStore checkpoints for the explicitly isolated probe world. */
public final class LoomWorldStoreRegion {
    private static final Object SAVE_LOCK = new Object();
    private static final Map<LoomRegionSnapshotOperation.Key, LoomRegionSnapshotOperation> SAVES = new HashMap<>();
    private static final Map<LoomRegionSnapshotOperation.Key, CompletableFuture<SaveResult>> SAVE_RESULTS = new HashMap<>();
    private static final Map<RegionId, LoomRegionSnapshotOperation.Key> ACTIVE_SAVES = new HashMap<>();
    private static final Map<RegionId, CompletableFuture<SaveResult>> ACTIVE_ADMISSIONS = new HashMap<>();
    private static final Map<RegionId, CompletableFuture<?>> ACTIVE_RESTORES = new HashMap<>();
    private static final Map<RegionId, Version> APPLIED = new ConcurrentHashMap<>();

    private LoomWorldStoreRegion() {
    }

    public static CompletableFuture<String> saveRegion(ServerLevel level, RegionPos region, UUID operationId,
                                                       long previousSequence) {
        return save(level, region, operationId, previousSequence).thenApply(SaveResult::commandString);
    }

    /**
     * Auto-save admission for a new operation. A failed operation already present in SAVES bypasses
     * this read entirely and retries with its original previous sequence and exact captured bytes.
     */
    static CompletableFuture<SaveResult> saveAdmitted(ServerLevel level, RegionPos region, UUID operationId) {
        String validation = validate(level, region, operationId, 0L);
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        LoomRegionSnapshotOperation.Key key = new LoomRegionSnapshotOperation.Key(
                id.world(), id.x(), id.z(), operationId);
        synchronized (SAVE_LOCK) {
            LoomRegionSnapshotOperation existing = SAVES.get(key);
            if (existing != null) {
                return save(level, region, operationId, existing.previousSequence());
            }
            CompletableFuture<SaveResult> active = ACTIVE_ADMISSIONS.get(id);
            if (active != null) {
                return active;
            }
            if (ACTIVE_SAVES.containsKey(id) || ACTIVE_RESTORES.containsKey(id)) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "another Region snapshot operation is already active for " + id));
            }
        }

        final CompletableFuture<SaveResult> result = new CompletableFuture<>();
        synchronized (SAVE_LOCK) {
            // The first check and publication are kept separate from client construction so no RPC or
            // blocking resource initialization occurs while holding SAVE_LOCK.
            if (ACTIVE_ADMISSIONS.putIfAbsent(id, result) != null) {
                return ACTIVE_ADMISSIONS.get(id);
            }
        }
        ClientSettings settings = clientSettings();
        CompletableFuture<Long> admission = CompletableFuture.supplyAsync(() -> {
            AcquiredLease acquired = acquire(id, settings);
            try {
                WorldStoreClient.StoredRegionSnapshot stored = readLatestOrNull(acquired, settings, id);
                Version latest = stored == null ? null : Version.from(stored);
                return admittedPreviousSequence(APPLIED.get(id), latest);
            } finally {
                acquired.control().close();
            }
        });
        CompletableFuture<SaveResult> execution = admission.thenCompose(
                previousSequence -> save(level, region, operationId, previousSequence));
        execution.whenComplete((value, failure) -> {
            synchronized (SAVE_LOCK) {
                ACTIVE_ADMISSIONS.remove(id, result);
            }
            if (failure == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(failure);
            }
        });
        return result;
    }

    /** Returns the immutable previous sequence of an admitted operation, if one has been registered. */
    static Long operationPreviousSequence(RegionId id, UUID operationId) {
        synchronized (SAVE_LOCK) {
            LoomRegionSnapshotOperation operation = SAVES.get(new LoomRegionSnapshotOperation.Key(
                    id.world(), id.x(), id.z(), operationId));
            return operation == null ? null : operation.previousSequence();
        }
    }

    /** Internal result channel used by auto-save to advance its optimistic sequence exactly once. */
    static CompletableFuture<SaveResult> save(ServerLevel level, RegionPos region, UUID operationId,
                                              long previousSequence) {
        String validation = validate(level, region, operationId, previousSequence);
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        LoomRegionSnapshotOperation.Key key = new LoomRegionSnapshotOperation.Key(
                id.world(), id.x(), id.z(), operationId);
        final LoomRegionSnapshotOperation operation;
        final CompletableFuture<SaveResult> result;
        try {
            synchronized (SAVE_LOCK) {
                if (ACTIVE_RESTORES.containsKey(id)) {
                    return CompletableFuture.failedFuture(new IllegalStateException(
                            "a Region snapshot restore is already active for " + id));
                }
                LoomRegionSnapshotOperation existing = SAVES.get(key);
                if (existing != null) {
                    existing.requireSameRequest(previousSequence);
                    CompletableFuture<SaveResult> existingResult = SAVE_RESULTS.get(key);
                    if (existingResult != null && !existingResult.isDone()) {
                        return existingResult;
                    }
                    // A completed explicit retry replays the exact operation over RPC. The journal
                    // must return its original receipt rather than merely hitting this JVM's cache.
                }
                LoomRegionSnapshotOperation.Key active = ACTIVE_SAVES.get(id);
                if (active != null) {
                    return CompletableFuture.failedFuture(new IllegalStateException(
                            "another Region snapshot save is already active for " + id + ": " + active.operationId()));
                }
                operation = existing == null
                        ? new LoomRegionSnapshotOperation(key, previousSequence, clientSettings().committer())
                        : existing;
                SAVES.put(key, operation);
                result = new CompletableFuture<>();
                SAVE_RESULTS.put(key, result);
                ACTIVE_SAVES.put(id, key);
            }
        } catch (RuntimeException exception) {
            return CompletableFuture.failedFuture(exception);
        }

        CompletableFuture<SaveResult> execution;
        try {
            execution = runSave(level, region, id, operation);
        } catch (Throwable throwable) {
            execution = CompletableFuture.failedFuture(throwable);
        }
        execution.whenComplete((value, failure) -> {
            synchronized (SAVE_LOCK) {
                ACTIVE_SAVES.remove(id, key);
                if (failure != null) {
                    SAVE_RESULTS.remove(key, result);
                }
            }
            if (failure == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(failure);
            }
        });
        return result;
    }

    private static CompletableFuture<SaveResult> runSave(ServerLevel level, RegionPos region, RegionId id,
                                                         LoomRegionSnapshotOperation operation) {
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        AtomicBoolean ticketHeld = new AtomicBoolean();
        AtomicReference<AcquiredLease> acquiredReference = new AtomicReference<>();
        CompletableFuture<SaveResult> execution = CompletableFuture.supplyAsync(() -> {
            AcquiredLease acquired = acquire(id, clientSettings());
            acquiredReference.set(acquired);
            operation.requireEpoch(acquired.lease().epoch());
            return acquired;
        }).thenCompose(acquired -> {
            ticketHeld.set(true);
            return LoomCheckpointProbe.loadAndHold(level, region, ticket)
                    .thenCompose(ignored -> LoomCheckpointProbe.scheduleCall(level, region,
                            () -> prepareSave(level, region, id, acquired, operation)))
                    .thenApplyAsync(prepared -> {
                        long sequence = operation.sequence() > 0L ? operation.replay() : operation.commit();
                        // A durable save is also the local baseline for the next fixed-delay cycle.
                        // Without this, only restored Regions could ever advance beyond sequence 1.
                        APPLIED.put(id, new Version(sequence, prepared.lease().epoch(), operation.key().operationId(),
                                ShreddedPaperConfiguration.get().loom.nodeId,
                                LoomRegionSnapshotOperation.REGION_CHUNKS, Version.checksum(operation.exactPayload())));
                        return new SaveResult(id, prepared.lease().epoch(), sequence,
                                LoomRegionSnapshotOperation.REGION_CHUNKS, operation.key().operationId());
                    });
        });
        return cleanup(execution, level, region, ticket, ticketHeld, acquiredReference);
    }

    /** Runs with the Region write lock; the commit RPC runs in a later, off-lock stage. */
    private static AcquiredLease prepareSave(ServerLevel level, RegionPos region, RegionId id,
                                             AcquiredLease acquired, LoomRegionSnapshotOperation operation) {
        requireNoPlayers(level);
        long epoch = acquired.lease().epoch();
        operation.requireEpoch(epoch);
        LoomWriteFence.armRegion(id.world(), id.x(), id.z(), epoch, acquired.authorizer());

        ChunkHolderManager manager = chunkHolderManager(level);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                manager.loadPoiChunk(x, z);
            }
        }
        if (!operation.hasCapture()) {
            if (operation.shouldPrepareFixture()) {
                LoomCheckpointFixture.prepare(level, region);
            }
            operation.initializeCapture(epoch, LoomRegionCheckpoint.capture(level, region, epoch));
        }
        return acquired;
    }

    /**
     * Recovers one startup target under the caller's shared monotonic deadline. The returned future
     * completes only after every admitted local operation, ticket and fence has been cleaned up.
     */
    static CompletableFuture<String> restoreOnStartup(ServerLevel level, RegionPos region, long deadlineNanos) {
        String validation = validate(level, region, UUID.randomUUID(), 0L);
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        final CompletableFuture<String> result = new CompletableFuture<>();
        synchronized (SAVE_LOCK) {
            if (ACTIVE_RESTORES.containsKey(id) || ACTIVE_SAVES.containsKey(id) || ACTIVE_ADMISSIONS.containsKey(id)) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "another Region snapshot operation is already active for " + id));
            }
            ACTIVE_RESTORES.put(id, result);
        }

        CompletableFuture<LoomWorldStoreStartupRestore.StartupOutcome> execution;
        try {
            execution = LoomWorldStoreStartupRestore.execute(level, region, id, deadlineNanos);
        } catch (Throwable throwable) {
            execution = CompletableFuture.failedFuture(throwable);
        }
        execution.whenComplete((outcome, failure) -> {
            synchronized (SAVE_LOCK) {
                ACTIVE_RESTORES.remove(id, result);
            }
            if (failure == null) {
                if (outcome.version() != null) {
                    APPLIED.put(id, outcome.version());
                }
                result.complete(outcome.logRecord());
            } else {
                result.completeExceptionally(failure);
            }
        });
        return result;
    }

    public static CompletableFuture<String> restoreRegion(ServerLevel level, RegionPos region) {
        return restore(level, region).thenApply(RestoreResult::commandString);
    }

    private static CompletableFuture<RestoreResult> restore(ServerLevel level, RegionPos region) {
        String validation = validate(level, region, UUID.randomUUID(), 0L);
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        final CompletableFuture<RestoreResult> result = new CompletableFuture<>();
        synchronized (SAVE_LOCK) {
            if (ACTIVE_RESTORES.containsKey(id) || ACTIVE_SAVES.containsKey(id) || ACTIVE_ADMISSIONS.containsKey(id)) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "another Region snapshot operation is already active for " + id));
            }
            ACTIVE_RESTORES.put(id, result);
        }

        CompletableFuture<RestoreResult> execution;
        try {
            execution = runRestore(level, region, id);
        } catch (Throwable throwable) {
            execution = CompletableFuture.failedFuture(throwable);
        }
        execution.whenComplete((value, failure) -> {
            synchronized (SAVE_LOCK) {
                ACTIVE_RESTORES.remove(id, result);
            }
            if (failure == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(failure);
            }
        });
        return result;
    }

    private static CompletableFuture<RestoreResult> runRestore(ServerLevel level, RegionPos region, RegionId id) {
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        AtomicBoolean ticketHeld = new AtomicBoolean();
        AtomicReference<AcquiredLease> acquiredReference = new AtomicReference<>();
        ClientSettings settings = clientSettings();
        CompletableFuture<RestoreResult> execution = CompletableFuture.supplyAsync(() -> {
            AcquiredLease acquired = acquire(id, settings);
            acquiredReference.set(acquired);
            return readLatest(acquired, settings, id, region);
        }).thenCompose(snapshot -> {
            RestoreMode mode = restoreMode(APPLIED.get(id), snapshot.version());
            ticketHeld.set(true);
            if (mode == RestoreMode.VALIDATE) {
                return LoomCheckpointProbe.loadAndHold(level, region, ticket)
                        .thenCompose(ignored -> LoomCheckpointProbe.scheduleCall(level, region,
                                () -> validateRestored(level, region, snapshot)));
            }
            return LoomCheckpointProbe.scheduleCall(level, region,
                    () -> materializeRestored(level, region, id, snapshot, ticket));
        });
        return cleanup(execution, level, region, ticket, ticketHeld, acquiredReference);
    }

    private static LoadedSnapshot readLatest(AcquiredLease acquired, ClientSettings settings,
                                             RegionId id, RegionPos region) {
        WorldStoreClient.StoredRegionSnapshot stored = readLatestOrNull(acquired, settings, id);
        if (stored == null) {
            throw new IllegalStateException("WorldStore has no committed Region snapshot to restore");
        }
        if (stored.sequence() <= 0L || stored.writtenEpoch() <= 0L
                || stored.operationId() == null || stored.writerNodeId() == null || stored.writerNodeId().isBlank()
                || stored.chunkCount() != LoomRegionSnapshotOperation.REGION_CHUNKS) {
            throw new IllegalStateException("WorldStore returned invalid Region snapshot metadata");
        }
        final long targetEpoch;
        try {
            targetEpoch = Math.addExact(stored.writtenEpoch(), 1L);
        } catch (ArithmeticException exception) {
            throw new IllegalStateException("Region snapshot epoch cannot be restored", exception);
        }
        if (acquired.lease().epoch() != targetEpoch) {
            throw new IllegalStateException("Region snapshot restore requires target epoch " + targetEpoch
                    + " (snapshot epoch + 1), acquired " + acquired.lease().epoch());
        }

        final LoomRegionCheckpoint.Capture capture;
        try {
            capture = LoomRegionCheckpoint.read(stored.payload());
        } catch (IOException exception) {
            throw new CompletionException(exception);
        }
        CompoundTag root = capture.data();
        if (capture.epoch() != stored.writtenEpoch() || !capture.world().equals(id.world())
                || capture.chunks() != stored.chunkCount()
                || root.getIntOr("RegionX", Integer.MIN_VALUE) != region.x
                || root.getIntOr("RegionZ", Integer.MIN_VALUE) != region.z
                || root.getIntOr("RegionShift", -1) != RegionPos.REGION_SHIFT) {
            throw new IllegalStateException("WorldStore Region snapshot does not match its receipt or target Region");
        }
        return new LoadedSnapshot(acquired, capture, Version.from(stored));
    }

    private static WorldStoreClient.StoredRegionSnapshot readLatestOrNull(AcquiredLease acquired,
                                                                          ClientSettings settings, RegionId id) {
        try (WorldStoreClient journal = settings.openJournal()) {
            return journal.readLatestRegionSnapshot(id, acquired.lease().epoch());
        } catch (StatusRuntimeException exception) {
            if (exception.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return null;
            }
            throw exception;
        }
    }

    private static RestoreResult materializeRestored(ServerLevel level, RegionPos region, RegionId id,
                                                     LoadedSnapshot snapshot, long ticket) {
        LoomRegionRestore.Result restored = materializeSnapshot(level, region, id, snapshot.acquired(),
                snapshot.capture(), ticket, 0L);
        APPLIED.put(id, snapshot.version());
        return new RestoreResult(id, snapshot.acquired().lease().epoch(), snapshot.version(),
                restored.loadedChunks(), true);
    }

    /** Zero deadline retains the explicit command's independent drain timeouts. */
    static LoomRegionRestore.Result materializeSnapshot(ServerLevel level, RegionPos region, RegionId id,
                                                        AcquiredLease acquired, LoomRegionCheckpoint.Capture capture,
                                                        long ticket, long deadlineNanos) {
        requireNoPlayers(level);
        Long startupDeadline = deadlineNanos == 0L ? null : Long.valueOf(deadlineNanos);
        requireStartupDeadline(startupDeadline);
        requireEmptyTarget(level, region, startupDeadline);
        long targetEpoch = acquired.lease().epoch();
        requireStartupDeadline(startupDeadline);
        LoomWriteFence.armRegion(id.world(), id.x(), id.z(), targetEpoch, acquired.authorizer());
        LoomRegionRestore.Result restored = LoomRegionRestore.restore(level, region, capture,
                ticket, targetEpoch, null, deadlineNanos);
        if (restored.epoch() != targetEpoch
                || restored.loadedChunks() != LoomRegionSnapshotOperation.REGION_CHUNKS) {
            throw new IllegalStateException("Moonrise did not restore the complete Region at the exact target epoch");
        }
        if (startupDeadline == null) {
            LoomRegionCheckpoint.verifyRestored(level, region, capture);
        } else {
            LoomRegionCheckpoint.verifyRestored(level, region, capture, deadlineNanos);
        }
        requireStartupDeadline(startupDeadline);
        LoomCheckpointFixture.fromCapture(region, capture).verify(level);
        requireStartupDeadline(startupDeadline);
        return restored;
    }

    /** Same-version restore deliberately performs no arm, scheduleSave, restore or journal commit. */
    private static RestoreResult validateRestored(ServerLevel level, RegionPos region, LoadedSnapshot snapshot) {
        requireNoPlayers(level);
        ChunkHolderManager manager = chunkHolderManager(level);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                manager.loadPoiChunk(x, z);
            }
        }
        LoomRegionCheckpoint.verifyRestored(level, region, snapshot.capture());
        LoomCheckpointFixture.fromCapture(region, snapshot.capture()).verify(level);
        return new RestoreResult(new RegionId(snapshot.capture().world(), region.x, region.z),
                snapshot.acquired().lease().epoch(), snapshot.version(), snapshot.capture().chunks(), false);
    }

    private static void requireEmptyTarget(ServerLevel level, RegionPos region) {
        requireEmptyTarget(level, region, null);
    }

    private static void requireEmptyTarget(ServerLevel level, RegionPos region, Long deadlineNanos) {
        ChunkHolderManager manager = chunkHolderManager(level);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                requireStartupDeadline(deadlineNanos);
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (level.getChunkSource().getChunkAtIfCachedImmediately(x, z) != null
                        || holder != null && (holder.getCurrentChunk() != null
                        || holder.getEntityChunk() != null || holder.getPoiChunk() != null)) {
                    throw new IllegalStateException("initial Region restore requires no loaded target chunk " + x + "," + z);
                }
                for (MoonriseRegionFileIO.RegionFileType type : new MoonriseRegionFileIO.RegionFileType[]{
                        MoonriseRegionFileIO.RegionFileType.CHUNK_DATA,
                        MoonriseRegionFileIO.RegionFileType.ENTITY_DATA,
                        MoonriseRegionFileIO.RegionFileType.POI_DATA}) {
                    MoonriseRegionFileIO.RegionDataController controller = MoonriseRegionFileIO.getControllerFor(level, type);
                    try {
                        if (((ChunkSystemRegionFileStorage) controller.getCache()).moonrise$getRegionFileIfExists(x, z) != null) {
                            throw new IllegalStateException("initial Region restore requires no target .mca for " + type
                                    + " at chunk " + x + "," + z);
                        }
                    } catch (IOException exception) {
                        throw new IllegalStateException("cannot verify that the target Region has no " + type
                                + " file at chunk " + x + "," + z, exception);
                    }
                }
                requireStartupDeadline(deadlineNanos);
            }
        }
    }

    private static void requireStartupDeadline(Long deadlineNanos) {
        if (deadlineNanos != null && deadlineNanos - System.nanoTime() <= 0L) {
            throw new IllegalStateException("WorldStore startup restore deadline exceeded");
        }
    }

    private static AcquiredLease acquire(RegionId id, ClientSettings settings) {
        RegionControlClient control = settings.openControl();
        try {
            Lease initial = control.acquire(id);
            Lease renewed = control.renew(id, initial.epoch());
            if (renewed.epoch() != initial.epoch() || !renewed.owner().equals(settings.nodeId())
                    || renewed.state() != Lease.State.LEADER || !renewed.expiresAt().isAfter(Instant.now())) {
                throw new IllegalStateException("Region snapshot requires the current owner lease");
            }
            LoomWriteFence.CommitAuthorizer authorizer =
                    (world, chunkX, chunkZ, writeEpoch) -> control.authorizeWrite(id, writeEpoch);
            return new AcquiredLease(control, renewed, authorizer);
        } catch (RuntimeException | Error throwable) {
            try {
                control.close();
            } catch (Throwable closeFailure) {
                throwable.addSuppressed(closeFailure);
            }
            throw throwable;
        }
    }

    private static CompletableFuture<Void> releaseSnapshotFence(ServerLevel level, RegionPos region,
                                                                 AcquiredLease acquired) {
        String world = regionId(level, region).world();
        if (!LoomWriteFence.hasSharedAuthorizer(world, region.x, region.z, acquired.authorizer())) {
            return CompletableFuture.completedFuture(null);
        }
        return LoomCheckpointProbe.scheduleCall(level, region, () -> {
            if (LoomWriteFence.hasSharedAuthorizer(world, region.x, region.z, acquired.authorizer())) {
                LoomRegionRestore.drain(level);
            }
            return null;
        }).handle((ignored, failure) -> {
            if (failure == null) {
                LoomWriteFence.disarmSharedRegionIfCurrent(world, region.x, region.z,
                        acquired.lease().epoch(), acquired.authorizer());
                return null;
            }
            try {
                LoomWriteFence.closeSharedRegionIfCurrent(world, region.x, region.z,
                        acquired.lease().epoch(), acquired.authorizer());
            } catch (Throwable closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw new CompletionException(failure);
        });
    }

    static <T> CompletableFuture<T> cleanup(CompletableFuture<T> execution, ServerLevel level, RegionPos region,
                                            long ticket, AtomicBoolean ticketHeld,
                                            AtomicReference<AcquiredLease> acquiredReference) {
        return execution.handle((value, failure) -> {
            CompletableFuture<Void> release = ticketHeld.get()
                    ? LoomCheckpointProbe.release(level, region, ticket)
                    : CompletableFuture.completedFuture(null);
            return release.handle((ignored, cleanupFailure) -> {
                AcquiredLease acquired = acquiredReference.getAndSet(null);
                AtomicReference<Throwable> cleanupError = new AtomicReference<>(cleanupFailure);
                CompletableFuture<Void> fenceRelease = acquired == null
                        ? CompletableFuture.completedFuture(null) : releaseSnapshotFence(level, region, acquired);
                return fenceRelease.handle((ignoredFence, fenceFailure) -> {
                    if (fenceFailure != null) {
                        if (cleanupError.get() == null) {
                            cleanupError.set(fenceFailure);
                        } else {
                            cleanupError.get().addSuppressed(fenceFailure);
                        }
                    }
                    if (acquired != null) {
                        try {
                            acquired.control().close();
                        } catch (Throwable closeFailure) {
                            if (cleanupError.get() == null) {
                                cleanupError.set(closeFailure);
                            } else {
                                cleanupError.get().addSuppressed(closeFailure);
                            }
                        }
                    }
                    if (failure != null) {
                        if (cleanupError.get() != null) {
                            failure.addSuppressed(cleanupError.get());
                        }
                        throw new CompletionException(failure);
                    }
                    if (cleanupError.get() != null) {
                        throw new CompletionException(cleanupError.get());
                    }
                    return value;
                });
            });
        }).thenCompose(future -> future).thenCompose(future -> future);
    }

    /** Reads the durable snapshot head without changing local chunks or appending a journal entry. */
    public static CompletableFuture<String> regionStatus(ServerLevel level, RegionPos region) {
        String validation = validate(level, region, UUID.randomUUID(), 0L);
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        ClientSettings settings = clientSettings();
        return CompletableFuture.supplyAsync(() -> {
            AcquiredLease acquired = acquire(id, settings);
            try {
                WorldStoreClient.StoredRegionSnapshot stored = readLatestOrNull(acquired, settings, id);
                if (stored == null) {
                    return "LOOM_WORLDSTORE_STATUS sequence=0 epoch=0 writer=none";
                }
                return "LOOM_WORLDSTORE_STATUS sequence=" + stored.sequence()
                        + " epoch=" + stored.writtenEpoch() + " writer=" + stored.writerNodeId();
            } finally {
                acquired.control().close();
            }
        });
    }

    /**
     * Probe-only stale snapshot commit. It reuses a committed local operation's exact payload and
     * receipt, never acquires the now-remote-owned lease, and never reads through the new epoch.
     */
    public static CompletableFuture<String> probeStaleRegion(ServerLevel level, RegionPos region, long staleEpoch) {
        String validation = validate(level, region, UUID.randomUUID(), 0L);
        if (validation == null && staleEpoch <= 0L) {
            validation = "stale Region snapshot epoch must be positive";
        }
        if (validation != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(validation));
        }
        RegionId id = regionId(level, region);
        final StaleProbe probe;
        synchronized (SAVE_LOCK) {
            LoomRegionSnapshotOperation selected = null;
            for (LoomRegionSnapshotOperation operation : SAVES.values()) {
                LoomRegionSnapshotOperation.Key key = operation.key();
                if (!key.region().equals(id) || operation.epoch() != staleEpoch || !operation.hasCapture()
                        || operation.sequence() <= 0L || operation.exactPayload() == null) {
                    continue;
                }
                if (selected == null || operation.sequence() > selected.sequence()) {
                    selected = operation;
                }
            }
            if (selected == null) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "stale Region probe requires a committed local operation at epoch " + staleEpoch));
            }
            probe = new StaleProbe(selected.exactPayload(), selected.sequence());
        }
        ClientSettings settings = clientSettings();
        return CompletableFuture.supplyAsync(() -> {
            UUID operationId = UUID.randomUUID();
            try (WorldStoreClient journal = settings.openJournal()) {
                long committed = journal.commitRegionSnapshot(id, staleEpoch, operationId, probe.sequence(),
                        LoomRegionSnapshotOperation.REGION_CHUNKS, LoomRegionSnapshotOperation.PAYLOAD_FORMAT,
                        probe.payload());
                throw new IllegalStateException("stale Region snapshot unexpectedly committed at sequence " + committed);
            } catch (StatusRuntimeException exception) {
                if (exception.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
                    throw exception;
                }
                return "LOOM_WORLDSTORE_STALE_REJECTED epoch=" + staleEpoch
                        + " sequence=" + probe.sequence() + " status=FAILED_PRECONDITION operation=" + operationId;
            }
        });
    }

    private static String validate(ServerLevel level, RegionPos region, UUID operationId, long previousSequence) {
        if (level == null || region == null || operationId == null
                || operationId.getMostSignificantBits() == 0L && operationId.getLeastSignificantBits() == 0L) {
            return "Region snapshot requires a level, Region and nonzero operation UUID";
        }
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        if (!config.worldStoreProbeEnabled || config.enabled || config.tickProbeEnabled
                || config.checkpointProbeEnabled || config.migrationProbeEnabled) {
            return "Region snapshots require the isolated WorldStore probe configuration";
        }
        if (RegionPos.REGION_SIZE != 8 || RegionPos.REGION_SHIFT != 3) {
            return "Region snapshots require an 8x8 Region";
        }
        if (!level.players().isEmpty()) {
            return "Region snapshots require no online players";
        }
        if (previousSequence < 0L) {
            return "Region snapshot previous sequence must be non-negative";
        }
        return null;
    }

    private static void requireNoPlayers(ServerLevel level) {
        if (!level.players().isEmpty()) {
            throw new IllegalStateException("Region snapshots require no online players");
        }
    }

    private static RegionId regionId(ServerLevel level, RegionPos region) {
        return new RegionId(WorldUtil.getWorldName(level), region.x, region.z);
    }

    private static ChunkHolderManager chunkHolderManager(ServerLevel level) {
        return ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
    }

    private static ClientSettings clientSettings() {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        return new ClientSettings(config.sidecarAddress, config.nodeId,
                Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis));
    }

    /** Pure admission policy, kept separate so the empty-store and restore-required cases are testable. */
    static long admittedPreviousSequence(Version applied, Version latest) {
        if (latest == null) {
            return 0L;
        }
        if (applied != null && applied.equals(latest)) {
            return latest.sequence();
        }
        throw new IllegalStateException("restore-required: latest Region snapshot is not the version materialized here");
    }

    static RestoreMode restoreMode(Version applied, Version latest) {
        if (latest == null) {
            throw new IllegalArgumentException("latest Region snapshot version is required");
        }
        if (applied == null) {
            return RestoreMode.MATERIALIZE;
        }
        if (!applied.equals(latest)) {
            throw new IllegalStateException("cannot overwrite a materialized Region with a different snapshot version");
        }
        return RestoreMode.VALIDATE;
    }

    enum RestoreMode {
        MATERIALIZE,
        VALIDATE
    }

    record Version(long sequence, long writtenEpoch, UUID operationId, String writerNodeId,
                   int chunkCount, String payloadChecksum) {
        Version {
            if (sequence <= 0L || writtenEpoch <= 0L || operationId == null || writerNodeId == null
                    || writerNodeId.isBlank() || chunkCount != LoomRegionSnapshotOperation.REGION_CHUNKS
                    || payloadChecksum == null || payloadChecksum.length() != 64) {
                throw new IllegalArgumentException("invalid stored Region snapshot version");
            }
        }

        static Version from(WorldStoreClient.StoredRegionSnapshot stored) {
            return new Version(stored.sequence(), stored.writtenEpoch(), stored.operationId(), stored.writerNodeId(),
                    stored.chunkCount(), checksum(stored.payload()));
        }

        private static String checksum(byte[] payload) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
            } catch (NoSuchAlgorithmException impossible) {
                throw new AssertionError(impossible);
            }
        }
    }

    record SaveResult(RegionId region, long epoch, long sequence, int chunks, UUID operationId) {
        String commandString() {
            return "LOOM_WORLDSTORE_COMMITTED epoch=" + this.epoch + " sequence=" + this.sequence
                    + " fixture=checkpoint world=" + this.region.world()
                    + " region=" + this.region.x() + "," + this.region.z()
                    + " chunks=" + this.chunks + " operation=" + this.operationId;
        }
    }

    private record RestoreResult(RegionId region, long epoch, Version version, int chunks, boolean rewritten) {
        String commandString() {
            return "LOOM_WORLDSTORE_REGION_RESTORED epoch=" + this.epoch
                    + " writtenEpoch=" + this.version.writtenEpoch()
                    + " sequence=" + this.version.sequence() + " chunks=" + this.chunks
                    + " reused=" + !this.rewritten
                    + " world=" + this.region.world() + " region=" + this.region.x() + "," + this.region.z()
                    + " operation=" + this.version.operationId();
        }
    }

    private record ClientSettings(String target, String nodeId, Duration leaseDuration, Duration timeout) {
        RegionControlClient openControl() {
            return new RegionControlClient(this.target, this.nodeId, this.leaseDuration, this.timeout);
        }

        WorldStoreClient openJournal() {
            return new WorldStoreClient(this.target, this.nodeId, this.timeout);
        }

        LoomRegionSnapshotOperation.Committer committer() {
            return (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) -> {
                try (WorldStoreClient client = this.openJournal()) {
                    return client.commitRegionSnapshot(region, epoch, operationId, previousSequence,
                            chunkCount, payloadFormat, exactPayload);
                }
            };
        }
    }

    private record StaleProbe(byte[] payload, long sequence) {
    }

    record AcquiredLease(RegionControlClient control, Lease lease,
                         LoomWriteFence.CommitAuthorizer authorizer) {
    }

    private record LoadedSnapshot(AcquiredLease acquired, LoomRegionCheckpoint.Capture capture, Version version) {
    }
}
