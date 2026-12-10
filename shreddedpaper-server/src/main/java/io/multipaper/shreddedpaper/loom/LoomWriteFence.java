package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * JVM-local write epochs plus explicitly region-scoped remote commit authorization.
 *
 * <p>Local epoch consistency is checked for every captured write. Remote authorization is only
 * attempted for a Region that has a registered authorizer and only for a positive epoch, so
 * Regions that are not part of a migration never talk to the shared authority.</p>
 */
public final class LoomWriteFence {
    private static final long PROBE_TIMEOUT_SECONDS = 30L;

    private static final LoomEpochTable EPOCHS = new LoomEpochTable();
    private static final ConcurrentHashMap<RegionKey, CommitAuthorizer> AUTHORIZERS = new ConcurrentHashMap<>();
    private static final AtomicLong DISCARDED_WRITES = new AtomicLong();
    private static final AtomicLong AUTHORIZATION_FAILURES = new AtomicLong();
    private static final AtomicReference<CommitGate> PROBE_GATE = new AtomicReference<>();
    private static final ThreadLocal<Long> PROBE_WRITE_EPOCH = new ThreadLocal<>();

    private LoomWriteFence() {
    }

    public static long activate(ServerLevel world, RegionPos region, long epoch) {
        return EPOCHS.activate(WorldUtil.getWorldName(world), region.x, region.z, epoch);
    }

    public static long capture(ServerLevel world, int chunkX, int chunkZ) {
        Long probeEpoch = PROBE_WRITE_EPOCH.get();
        if (probeEpoch != null) {
            return probeEpoch;
        }
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        return EPOCHS.current(WorldUtil.getWorldName(world), region.x, region.z);
    }

    /** Test-only queued-write epoch override. Never set by the ordinary tick/save path. */
    public static <T> T withProbeWriteEpoch(long epoch, Supplier<T> action) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("probe write epoch must be positive");
        }
        Long previous = PROBE_WRITE_EPOCH.get();
        PROBE_WRITE_EPOCH.set(epoch);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                PROBE_WRITE_EPOCH.remove();
            } else {
                PROBE_WRITE_EPOCH.set(previous);
            }
        }
    }

    /**
     * Local consistency check only. This is used by capture/restore verification and must never
     * perform a remote authorization or wait at a probe gate.
     */
    public static void require(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        EPOCHS.require(WorldUtil.getWorldName(world), region.x, region.z, epoch);
    }

    /** Registers a remote authorizer for exactly one Region; other Regions stay local-only. */
    public static void registerAuthorizer(ServerLevel world, RegionPos region, CommitAuthorizer authorizer) {
        if (authorizer == null) {
            throw new IllegalArgumentException("authorizer is required");
        }
        AUTHORIZERS.put(new RegionKey(WorldUtil.getWorldName(world), region.x, region.z), authorizer);
    }

    public static void unregisterAuthorizer(ServerLevel world, RegionPos region) {
        AUTHORIZERS.remove(new RegionKey(WorldUtil.getWorldName(world), region.x, region.z));
    }

    public static boolean hasAuthorizer(ServerLevel world, RegionPos region) {
        return AUTHORIZERS.containsKey(new RegionKey(WorldUtil.getWorldName(world), region.x, region.z));
    }

    /**
     * True when a storage-layer runtime failure must be treated as a failed write so the task
     * retains its data instead of disappearing as if the write had succeeded. Ordinary
     * unfenced Regions keep their existing IOException-only failure behavior.
     */
    public static boolean isFenced(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        if (epoch > 0) {
            return true;
        }
        try {
            RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
            String worldName = WorldUtil.getWorldName(world);
            return EPOCHS.current(worldName, region.x, region.z) > 0
                    || AUTHORIZERS.containsKey(new RegionKey(worldName, region.x, region.z));
        } catch (RuntimeException exception) {
            // A metadata failure must not make a storage failure look like a successful write.
            return true;
        }
    }

    /**
     * Called only at the actual storage commit boundary. The probe gate is awaited first, then the
     * local epoch is checked, and finally the Region-scoped remote authorizer is consulted.
     *
     * <p>Only a gRPC {@code FAILED_PRECONDITION} from the shared authority is a stale write.
     * Identity/permission/malformed responses, UNAVAILABLE/DEADLINE and gate timeouts are
     * authorization failures and must not delete data as if the epoch were stale.</p>
     *
     * @return the consumed probe gate, or {@code null} when this write was not gated
     */
    public static CommitGate beginCommit(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        String worldName = WorldUtil.getWorldName(world);
        CommitGate gate = awaitProbeGate(worldName, chunkX, chunkZ, epoch);
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        try {
            EPOCHS.require(worldName, region.x, region.z, epoch);
            if (epoch <= 0) {
                // An untagged Region is local-only by definition.
                return gate;
            }
            CommitAuthorizer authorizer = AUTHORIZERS.get(new RegionKey(worldName, region.x, region.z));
            if (authorizer == null) {
                // Unregistered Regions never remote-authorize.
                return gate;
            }
            try {
                authorizer.authorize(worldName, chunkX, chunkZ, epoch);
            } catch (StatusRuntimeException exception) {
                if (exception.getStatus().getCode() == Status.Code.FAILED_PRECONDITION) {
                    throw new LoomEpochTable.StaleWriteException(
                            "shared authority rejected stale write epoch " + epoch + ": " + exception.getStatus());
                }
                throw new AuthorizationFailureException(
                        "shared authority could not authorize write epoch " + epoch + ": " + exception.getStatus(),
                        exception, exception.getStatus().getCode().name());
            } catch (LoomEpochTable.StaleWriteException | AuthorizationFailureException exception) {
                throw exception;
            } catch (RuntimeException exception) {
                throw new AuthorizationFailureException(
                        "malformed shared authority response for write epoch " + epoch, exception, "LOCAL");
            }
            return gate;
        } catch (LoomEpochTable.StaleWriteException exception) {
            stale(gate);
            throw exception;
        } catch (AuthorizationFailureException exception) {
            AUTHORIZATION_FAILURES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED, exception.status(), exception.getMessage());
            throw exception;
        } catch (RuntimeException exception) {
            AUTHORIZATION_FAILURES.incrementAndGet();
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "write authorization failed for epoch " + epoch, exception, "LOCAL");
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED, failure.status(), failure.getMessage());
            throw failure;
        }
    }

    /** Records that the gated write reached the storage commit successfully. */
    public static void committed(CommitGate gate) {
        finishProbeGate(gate, CommitOutcome.COMMITTED);
    }

    /** Records a stale rejection exactly once, including the last-moment local check. */
    public static void stale(CommitGate gate) {
        DISCARDED_WRITES.incrementAndGet();
        finishProbeGate(gate, CommitOutcome.STALE_DISCARDED);
    }

    /** Records that the gated write failed in the ordinary storage layer. */
    public static void ioFailed(CommitGate gate) {
        finishProbeGate(gate, CommitOutcome.IO_FAILED);
    }

    public static long discardedWrites() {
        return DISCARDED_WRITES.get();
    }

    public static long authorizationFailures() {
        return AUTHORIZATION_FAILURES.get();
    }

    /** Test-only gate used by the explicitly enabled probes. Arms exactly one write. */
    public static CommitGate armProbeGate(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("a probe gate requires a positive epoch");
        }
        CommitGate gate = new CommitGate(WorldUtil.getWorldName(world), chunkX, chunkZ, epoch);
        if (!PROBE_GATE.compareAndSet(null, gate)) {
            throw new IllegalStateException("a checkpoint commit gate is already armed");
        }
        return gate;
    }

    /**
     * Releases a blocked gated write and atomically disarms the unclaimed gate.
     *
     * <p>A claimed gate is left for its write to settle so the caller observes the actual
     * commit outcome. An unclaimed gate can never be observed any more, so its outcome is
     * completed exceptionally exactly once instead of stranding a waiter.</p>
     */
    public static void releaseProbeGate() {
        CommitGate gate = PROBE_GATE.getAndSet(null);
        if (gate != null) {
            gate.release();
            gate.abandonIfUnclaimed("checkpoint commit gate was released before its write was observed");
        }
    }

    /** Atomically removes a gate that will never be observed by its write. */
    public static void abandonProbeGate(CommitGate gate) {
        if (gate == null) {
            return;
        }
        // The CAS may race with releaseProbeGate(); the gate's own state makes exact-once
        // settlement safe in either order.
        PROBE_GATE.compareAndSet(gate, null);
        gate.release();
        gate.abandonIfUnclaimed("checkpoint commit gate was abandoned");
    }

    private static CommitGate awaitProbeGate(String worldName, int chunkX, int chunkZ, long epoch) {
        CommitGate gate = PROBE_GATE.get();
        if (gate == null || !gate.matches(worldName, chunkX, chunkZ, epoch) || !gate.claim()) {
            return null;
        }
        gate.entered().countDown();
        try {
            if (!gate.releaseLatch().await(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                AUTHORIZATION_FAILURES.incrementAndGet();
                finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED, "GATE_TIMEOUT",
                        "timed out waiting for the checkpoint commit gate");
                throw new AuthorizationFailureException("timed out waiting for the checkpoint commit gate");
            }
            return gate;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            AUTHORIZATION_FAILURES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED, "GATE_INTERRUPTED",
                    "interrupted at the checkpoint commit gate");
            throw new AuthorizationFailureException("interrupted at the checkpoint commit gate", exception);
        }
    }

    private static void finishProbeGate(CommitGate gate, CommitOutcome outcome) {
        finishProbeGate(gate, outcome, null, null);
    }

    private static void finishProbeGate(CommitGate gate, CommitOutcome outcome, String failureStatus,
                                        String failureDetail) {
        if (gate == null) {
            return;
        }
        // The write keeps its own gate reference, so settling the outcome is safe even when
        // releaseProbeGate() already disarmed the shared slot.
        if (failureStatus != null) {
            gate.recordAuthorizationFailure(failureStatus, failureDetail);
        }
        PROBE_GATE.compareAndSet(gate, null);
        gate.settle(outcome);
    }

    public static void clear() {
        EPOCHS.clear();
        AUTHORIZERS.clear();
        CommitGate gate = PROBE_GATE.getAndSet(null);
        if (gate != null) {
            gate.release();
            gate.abandonIfUnclaimed("checkpoint commit gate was cleared");
        }
    }

    @FunctionalInterface
    public interface CommitAuthorizer {
        void authorize(String world, int chunkX, int chunkZ, long epoch);
    }

    public enum CommitOutcome {
        STALE_DISCARDED,
        COMMITTED,
        AUTHORIZATION_FAILED,
        IO_FAILED
    }

    /** A single-use gate matched on world, chunk and captured epoch. */
    public static final class CommitGate {
        private enum State {
            AVAILABLE,
            CLAIMED,
            SETTLED
        }

        private final String world;
        private final int chunkX;
        private final int chunkZ;
        private final long epoch;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final CompletableFuture<CommitOutcome> outcome = new CompletableFuture<>();
        private final AtomicReference<State> state = new AtomicReference<>(State.AVAILABLE);
        private final AtomicReference<AuthorizationFailure> authorizationFailure = new AtomicReference<>();

        private CommitGate(String world, int chunkX, int chunkZ, long epoch) {
            this.world = world;
            this.chunkX = chunkX;
            this.chunkZ = chunkZ;
            this.epoch = epoch;
        }

        public String world() {
            return this.world;
        }

        public int chunkX() {
            return this.chunkX;
        }

        public int chunkZ() {
            return this.chunkZ;
        }

        public long epoch() {
            return this.epoch;
        }

        public CountDownLatch entered() {
            return this.entered;
        }

        public CountDownLatch releaseLatch() {
            return this.released;
        }

        public CompletableFuture<CommitOutcome> outcome() {
            return this.outcome;
        }

        public void release() {
            this.released.countDown();
        }

        public boolean awaitEntered(long timeout, TimeUnit unit) throws InterruptedException {
            return this.entered.await(timeout, unit);
        }

        public CommitOutcome awaitOutcome(long timeout, TimeUnit unit) {
            try {
                return this.outcome.get(timeout, unit);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting the checkpoint commit outcome", exception);
            } catch (ExecutionException exception) {
                throw new IllegalStateException("checkpoint commit outcome failed", exception.getCause());
            } catch (TimeoutException exception) {
                throw new IllegalStateException("timed out awaiting the checkpoint commit outcome", exception);
            }
        }

        /** The first non-stale failure observed for this gate, if any. */
        public AuthorizationFailure authorizationFailure() {
            return this.authorizationFailure.get();
        }

        private boolean matches(String world, int chunkX, int chunkZ, long epoch) {
            return this.world.equals(world) && this.chunkX == chunkX && this.chunkZ == chunkZ && this.epoch == epoch;
        }

        private boolean claim() {
            return this.state.compareAndSet(State.AVAILABLE, State.CLAIMED);
        }

        private void recordAuthorizationFailure(String status, String detail) {
            this.authorizationFailure.compareAndSet(null, new AuthorizationFailure(status, detail));
        }

        /**
         * Settles an unclaimed gate as abandoned. A claimed gate is left alone because its write
         * owns the outcome and will settle it at the real commit boundary.
         */
        private void abandonIfUnclaimed(String reason) {
            if (this.state.compareAndSet(State.AVAILABLE, State.SETTLED)) {
                this.outcome.completeExceptionally(new IllegalStateException(reason));
            }
        }

        private void settle(CommitOutcome result) {
            State previous = this.state.getAndSet(State.SETTLED);
            if (previous != State.SETTLED) {
                this.outcome.complete(result);
            }
        }
    }

    /** The observed authorization failure attached to a gated write outcome. */
    public record AuthorizationFailure(String status, String detail) {
        public AuthorizationFailure {
            if (status == null || status.isBlank()) {
                throw new IllegalArgumentException("authorization failure status is required");
            }
            detail = detail == null ? "" : detail;
        }

        /** True only when the authority reported a naturally expired Region lease. */
        public boolean leaseExpired() {
            return this.detail.toLowerCase(java.util.Locale.ROOT).contains("lease expired");
        }
    }

    /** Non-stale authorization failure. The write must not be treated as discarded stale data. */
    public static final class AuthorizationFailureException extends IllegalStateException {
        private final String status;

        public AuthorizationFailureException(String message) {
            this(message, null, "LOCAL");
        }

        public AuthorizationFailureException(String message, Throwable cause) {
            this(message, cause, "LOCAL");
        }

        public AuthorizationFailureException(String message, Throwable cause, String status) {
            super(message, cause);
            if (status == null || status.isBlank()) {
                throw new IllegalArgumentException("authorization failure status is required");
            }
            this.status = status;
        }

        /** gRPC status code name, or a local marker such as LOCAL/GATE_TIMEOUT. */
        public String status() {
            return this.status;
        }
    }

    private record RegionKey(String world, int regionX, int regionZ) {
        private RegionKey {
            if (world == null || world.isBlank()) {
                throw new IllegalArgumentException("world is required");
            }
        }
    }
}
