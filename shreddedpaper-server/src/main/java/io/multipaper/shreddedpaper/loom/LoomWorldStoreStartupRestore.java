package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.concurrentutil.util.Priority;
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
import net.minecraft.world.level.ChunkPos;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Per-target, fail-closed startup recovery. No method in this class commits a WorldStore write. */
final class LoomWorldStoreStartupRestore {
    private static final long RETRY_DELAY_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
    private static final MoonriseRegionFileIO.RegionFileType[] TYPES = {
            MoonriseRegionFileIO.RegionFileType.CHUNK_DATA,
            MoonriseRegionFileIO.RegionFileType.ENTITY_DATA,
            MoonriseRegionFileIO.RegionFileType.POI_DATA
    };

    private LoomWorldStoreStartupRestore() {
    }

    static CompletableFuture<StartupOutcome> execute(ServerLevel level, RegionPos region, RegionId id,
                                                     long deadlineNanos) {
        if (deadlineNanos - System.nanoTime() <= 0L) {
            return CompletableFuture.failedFuture(deadlineExceeded());
        }
        ClientSettings settings = new ClientSettings();
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        AtomicBoolean ticketHeld = new AtomicBoolean();
        AtomicReference<LoomWorldStoreRegion.AcquiredLease> acquiredReference = new AtomicReference<>();
        CompletableFuture<StartupOutcome> execution = attempt(level, region, id, settings, deadlineNanos, 1)
                .thenCompose(decision -> switch (decision.mode()) {
                    case MISSING -> CompletableFuture.completedFuture(new StartupOutcome(missingLog(id), null));
                    case REUSE -> CompletableFuture.completedFuture(new StartupOutcome(
                            restoredLog(id, decision.lease().epoch(), decision.snapshot().version(), true),
                            decision.snapshot().version()));
                    case MATERIALIZE -> {
                        requireRemaining(deadlineNanos);
                        // One channel is shared by the whole Moonrise authorization batch. Each new
                        // auth is gated on the remaining budget; admitted I/O is allowed to settle.
                        RegionControlClient control = settings.openControl(deadlineNanos);
                        LoomWriteFence.CommitAuthorizer authorizer = (world, chunkX, chunkZ, writeEpoch) -> {
                            requireRemaining(deadlineNanos);
                            control.authorizeWrite(id, writeEpoch);
                        };
                        LoomWorldStoreRegion.AcquiredLease acquired = new LoomWorldStoreRegion.AcquiredLease(
                                control, decision.lease(), authorizer);
                        acquiredReference.set(acquired);
                        ticketHeld.set(true);
                        yield LoomCheckpointProbe.scheduleCall(level, region, deadlineNanos,
                                () -> LoomWorldStoreRegion.materializeSnapshot(level, region, id, acquired,
                                        decision.snapshot().capture(), ticket, deadlineNanos))
                                .thenApply(restored -> new StartupOutcome(
                                        restoredLog(id, acquired.lease().epoch(), decision.snapshot().version(), false),
                                        decision.snapshot().version()));
                    }
                });
        return LoomWorldStoreRegion.cleanup(execution, level, region, ticket, ticketHeld, acquiredReference);
    }

    /** Only this pre-materialization chain is retryable; the absolute deadline, not an attempt cap, bounds it. */
    private static CompletableFuture<Decision> attempt(ServerLevel level, RegionPos region, RegionId id,
                                                       ClientSettings settings, long deadlineNanos, int attempt) {
        CompletableFuture<Decision> current = CompletableFuture.supplyAsync(
                        () -> readAttempt(id, settings, deadlineNanos))
                .thenCompose(read -> LoomCheckpointProbe.scheduleCall(level, region, deadlineNanos,
                        () -> inspect(level, region, id, read, deadlineNanos)))
                .thenCompose(decision -> {
                    if (decision.mode() != Mode.MATERIALIZE) {
                        return CompletableFuture.completedFuture(decision);
                    }
                    return CompletableFuture.supplyAsync(() -> renew(decision, id, settings, deadlineNanos));
                });
        return current.handle((decision, failure) -> {
            Throwable cause = unwrap(failure);
            if (failure == null) {
                return CompletableFuture.completedFuture(decision);
            }
            if (!(cause instanceof RetryableFailure retryable)) {
                return CompletableFuture.<Decision>failedFuture(cause);
            }
            long remaining = remaining(deadlineNanos);
            long delay = Math.min(retryable.delayNanos(), remaining);
            if (delay <= 0L) {
                return CompletableFuture.<Decision>failedFuture(deadlineExceeded());
            }
            return CompletableFuture.supplyAsync(() -> null,
                            CompletableFuture.delayedExecutor(delay, TimeUnit.NANOSECONDS))
                    .thenCompose(ignored -> {
                        requireRemaining(deadlineNanos);
                        return attempt(level, region, id, settings, deadlineNanos, attempt + 1);
                    });
        }).thenCompose(future -> future);
    }

    private static ReadAttempt readAttempt(RegionId id, ClientSettings settings, long deadlineNanos) {
        final Lease lease;
        try (RegionControlClient control = settings.openControl(deadlineNanos)) {
            try {
                lease = control.acquire(id);
            } catch (StatusRuntimeException exception) {
                throw retryableRpc(exception, true);
            }
        } catch (RetryableFailure exception) {
            throw exception;
        }
        requireCurrentLease(lease, settings.nodeId);
        final WorldStoreClient.StoredRegionSnapshot stored;
        try (WorldStoreClient journal = settings.openJournal(deadlineNanos)) {
            try {
                stored = journal.readLatestRegionSnapshot(id, lease.epoch());
            } catch (StatusRuntimeException exception) {
                if (exception.getStatus().getCode() == Status.Code.NOT_FOUND) {
                    return new ReadAttempt(lease, null);
                }
                throw retryableRpc(exception, false);
            }
        }
        return new ReadAttempt(lease, validateSnapshot(stored, id));
    }

    private static Decision renew(Decision decision, RegionId id, ClientSettings settings, long deadlineNanos) {
        Lease initial = decision.lease();
        final Lease renewed;
        try (RegionControlClient control = settings.openControl(deadlineNanos)) {
            try {
                renewed = control.renew(id, initial.epoch());
            } catch (StatusRuntimeException exception) {
                throw retryableRpc(exception, true);
            }
        }
        requireCurrentLease(renewed, settings.nodeId);
        if (renewed.epoch() != initial.epoch()) {
            throw new RetryableFailure("Region lease epoch changed during startup renewal", RETRY_DELAY_NANOS);
        }
        return new Decision(Mode.MATERIALIZE, renewed, decision.snapshot());
    }

    private static Snapshot validateSnapshot(WorldStoreClient.StoredRegionSnapshot stored, RegionId id) {
        if (stored == null || stored.sequence() <= 0L || stored.writtenEpoch() <= 0L
                || stored.operationId() == null || stored.writerNodeId() == null || stored.writerNodeId().isBlank()
                || stored.chunkCount() != LoomRegionSnapshotOperation.REGION_CHUNKS) {
            throw new IllegalStateException("WorldStore returned invalid Region snapshot metadata");
        }
        try {
            Math.addExact(stored.writtenEpoch(), 1L);
        } catch (ArithmeticException exception) {
            throw new IllegalStateException("Region snapshot epoch cannot be restored", exception);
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
                || root.getIntOr("RegionX", Integer.MIN_VALUE) != id.x()
                || root.getIntOr("RegionZ", Integer.MIN_VALUE) != id.z()
                || root.getIntOr("RegionShift", -1) != RegionPos.REGION_SHIFT) {
            throw new IllegalStateException("WorldStore Region snapshot does not match its receipt or target Region");
        }
        // Validate the controlled fixture before any local decision or write. Read-only reuse relies
        // on strict entity equality rather than loading the fixture to verify it.
        LoomCheckpointFixture.fromCapture(new RegionPos(id.x(), id.z()), capture);
        return new Snapshot(capture, LoomWorldStoreRegion.Version.from(stored));
    }

    private static Decision inspect(ServerLevel level, RegionPos region, RegionId id,
                                    ReadAttempt read, long deadlineNanos) {
        requireRemaining(deadlineNanos);
        if (!level.players().isEmpty()) {
            throw new IllegalStateException("Region startup restore requires no online players");
        }
        boolean empty = isEmptyAndQuiescent(level, region, deadlineNanos);
        if (read.snapshot() == null) {
            if (!empty) {
                throw new IllegalStateException("WorldStore is missing the primary snapshot for a nonempty local Region");
            }
            return new Decision(Mode.MISSING, read.lease(), null);
        }
        Snapshot snapshot = read.snapshot();
        long acquiredEpoch = read.lease().epoch();
        if (!empty) {
            verifyPersisted(level, region, snapshot.capture(), deadlineNanos);
            if (acquiredEpoch < snapshot.version().writtenEpoch()) {
                throw new IllegalStateException("read-only startup reuse requires an authorized epoch >= writtenEpoch");
            }
            return new Decision(Mode.REUSE, read.lease(), snapshot);
        }

        long targetEpoch = targetEpoch(snapshot.version().writtenEpoch());
        if (acquiredEpoch == snapshot.version().writtenEpoch()) {
            // Do not renew the original writer's epoch: a fresh target must wait for it to expire.
            throw new RetryableFailure("fresh startup target is waiting for the snapshot writer lease to expire",
                    expiryDelay(read.lease()));
        }
        if (acquiredEpoch != targetEpoch) {
            throw new IllegalStateException("fresh startup restore requires exact target epoch " + targetEpoch
                    + ", acquired " + acquiredEpoch);
        }
        return new Decision(Mode.MATERIALIZE, read.lease(), snapshot);
    }

    private static boolean isEmptyAndQuiescent(ServerLevel level, RegionPos region, long deadlineNanos) {
        boolean empty = true;
        ChunkHolderManager manager = manager(level);
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                requireRemaining(deadlineNanos);
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (level.getChunkSource().getChunkAtIfCachedImmediately(x, z) != null
                        || holder != null && (holder.getCurrentChunk() != null
                        || holder.getEntityChunk() != null || holder.getPoiChunk() != null)) {
                    throw new IllegalStateException("startup recovery requires no loaded target chunk " + x + "," + z);
                }
                for (MoonriseRegionFileIO.RegionFileType type : TYPES) {
                    requireNoInflight(level, x, z, type);
                    try {
                        if (LoomPersistedRegionReader.hasPersistedData(level, x, z, type)) {
                            empty = false;
                        }
                    } catch (IOException exception) {
                        throw new IllegalStateException("cannot verify persisted " + type + " at " + x + "," + z,
                                exception);
                    }
                }
            }
        }
        return empty;
    }

    private static void verifyPersisted(ServerLevel level, RegionPos region,
                                        LoomRegionCheckpoint.Capture capture, long deadlineNanos) {
        CompoundTag chunks = capture.data().getCompound("Chunks").orElseThrow();
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                CompoundTag expected = chunks.getCompound(Long.toString(ChunkPos.pack(x, z))).orElse(null);
                if (expected == null) {
                    throw new IllegalStateException("checkpoint is missing chunk " + x + "," + z);
                }
                CompoundTag actualChunk = readPersisted(level, x, z,
                        MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, deadlineNanos);
                CompoundTag actualEntities = readPersisted(level, x, z,
                        MoonriseRegionFileIO.RegionFileType.ENTITY_DATA, deadlineNanos);
                CompoundTag actualPoi = readPersisted(level, x, z,
                        MoonriseRegionFileIO.RegionFileType.POI_DATA, deadlineNanos);
                LoomRegionCheckpoint.verifyPersisted(x, z, expected, actualChunk, actualEntities, actualPoi);
            }
        }
        // Prove that neither a queued write nor a loaded in-memory target appeared during disk reads.
        isEmptyAndQuiescent(level, region, deadlineNanos);
    }

    private static CompoundTag readPersisted(ServerLevel level, int x, int z,
                                             MoonriseRegionFileIO.RegionFileType type, long deadlineNanos) {
        requireRemaining(deadlineNanos);
        requireNoInflight(level, x, z, type);
        try {
            CompoundTag result = LoomPersistedRegionReader.read(level, x, z, type);
            // Native disk reads cannot be aborted by a future timeout; fail only after the read exits.
            requireRemaining(deadlineNanos);
            requireNoInflight(level, x, z, type);
            return result;
        } catch (IOException exception) {
            throw new IllegalStateException("cannot read persisted " + type + " at " + x + "," + z, exception);
        }
    }

    private static void requireNoInflight(ServerLevel level, int x, int z,
                                          MoonriseRegionFileIO.RegionFileType type) {
        if (MoonriseRegionFileIO.getPriority(level, x, z, type) != Priority.COMPLETING) {
            throw new IllegalStateException("startup read-only verification found in-flight " + type
                    + " at " + x + "," + z);
        }
    }

    private static ChunkHolderManager manager(ServerLevel level) {
        return ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
    }

    private static void requireCurrentLease(Lease lease, String nodeId) {
        if (!lease.owner().equals(nodeId) || lease.state() != Lease.State.LEADER
                || !lease.expiresAt().isAfter(Instant.now())) {
            throw new RetryableFailure("Region startup restore does not own a current leader lease",
                    RETRY_DELAY_NANOS);
        }
    }

    private static RetryableFailure retryableRpc(StatusRuntimeException exception, boolean leaseOperation) {
        Status.Code code = exception.getStatus().getCode();
        if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                || leaseOperation && (code == Status.Code.FAILED_PRECONDITION || code == Status.Code.ABORTED)) {
            return new RetryableFailure("transient Region startup RPC failure: " + code, RETRY_DELAY_NANOS, exception);
        }
        throw exception;
    }

    private static long expiryDelay(Lease lease) {
        long expiry;
        try {
            expiry = Duration.between(Instant.now(), lease.expiresAt()).plusMillis(10L).toNanos();
        } catch (ArithmeticException exception) {
            expiry = Long.MAX_VALUE;
        }
        return Math.max(RETRY_DELAY_NANOS, expiry);
    }

    static long targetEpoch(long writtenEpoch) {
        try {
            return Math.addExact(writtenEpoch, 1L);
        } catch (ArithmeticException exception) {
            throw new IllegalStateException("Region snapshot epoch cannot be restored", exception);
        }
    }

    static String missingLog(RegionId id) {
        return "LOOM_WORLDSTORE_STARTUP_MISSING world=" + id.world()
                + " region=" + id.x() + "," + id.z();
    }

    static String restoredLog(RegionId id, long epoch, LoomWorldStoreRegion.Version version, boolean reused) {
        return "LOOM_WORLDSTORE_STARTUP_RESTORED epoch=" + epoch
                + " writtenEpoch=" + version.writtenEpoch() + " sequence=" + version.sequence()
                + " chunks=" + version.chunkCount() + " reused=" + reused
                + " world=" + id.world() + " region=" + id.x() + "," + id.z();
    }

    static long remaining(long deadlineNanos) {
        return deadlineNanos - System.nanoTime();
    }

    static void requireRemaining(long deadlineNanos) {
        if (remaining(deadlineNanos) <= 0L) {
            throw deadlineExceeded();
        }
    }

    static IllegalStateException deadlineExceeded() {
        return new IllegalStateException("WorldStore startup restore deadline exceeded");
    }

    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    }

    private enum Mode {
        MISSING,
        REUSE,
        MATERIALIZE
    }

    private record ClientSettings(String target, String nodeId, Duration leaseDuration, Duration timeout) {
        ClientSettings() {
            this(currentConfig());
        }

        private ClientSettings(ShreddedPaperConfiguration.Loom config) {
            this(config.sidecarAddress, config.nodeId, Duration.ofMillis(config.leaseDurationMillis),
                    Duration.ofMillis(config.rpcTimeoutMillis));
        }

        private static ShreddedPaperConfiguration.Loom currentConfig() {
            return ShreddedPaperConfiguration.get().loom;
        }

        RegionControlClient openControl(long deadlineNanos) {
            return new RegionControlClient(this.target, this.nodeId, this.leaseDuration, rpcTimeout(deadlineNanos));
        }

        WorldStoreClient openJournal(long deadlineNanos) {
            return new WorldStoreClient(this.target, this.nodeId, rpcTimeout(deadlineNanos));
        }

        private Duration rpcTimeout(long deadlineNanos) {
            long remaining = remaining(deadlineNanos);
            if (remaining <= 0L) {
                throw deadlineExceeded();
            }
            return Duration.ofNanos(Math.min(this.timeout.toNanos(), remaining));
        }
    }

    private record Snapshot(LoomRegionCheckpoint.Capture capture, LoomWorldStoreRegion.Version version) {
    }

    private record ReadAttempt(Lease lease, Snapshot snapshot) {
    }

    private record Decision(Mode mode, Lease lease, Snapshot snapshot) {
    }

    record StartupOutcome(String logRecord, LoomWorldStoreRegion.Version version) {
    }

    private static final class RetryableFailure extends RuntimeException {
        private final long delayNanos;

        RetryableFailure(String message, long delayNanos) {
            super(message);
            this.delayNanos = delayNanos;
        }

        RetryableFailure(String message, long delayNanos, Throwable cause) {
            super(message, cause);
            this.delayNanos = delayNanos;
        }

        long delayNanos() {
            return this.delayNanos;
        }
    }
}
