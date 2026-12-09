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

    private LoomWriteFence() {
    }

    public static long activate(ServerLevel world, RegionPos region, long epoch) {
        return EPOCHS.activate(WorldUtil.getWorldName(world), region.x, region.z, epoch);
    }

    public static long capture(ServerLevel world, int chunkX, int chunkZ) {
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        return EPOCHS.current(WorldUtil.getWorldName(world), region.x, region.z);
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
                        "shared authority could not authorize write epoch " + epoch + ": " + exception.getStatus(), exception);
            } catch (LoomEpochTable.StaleWriteException | AuthorizationFailureException exception) {
                throw exception;
            } catch (RuntimeException exception) {
                throw new AuthorizationFailureException(
                        "malformed shared authority response for write epoch " + epoch, exception);
            }
            return gate;
        } catch (LoomEpochTable.StaleWriteException exception) {
            DISCARDED_WRITES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.STALE_DISCARDED);
            throw exception;
        } catch (AuthorizationFailureException exception) {
            AUTHORIZATION_FAILURES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED);
            throw exception;
        } catch (RuntimeException exception) {
            AUTHORIZATION_FAILURES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED);
            throw new AuthorizationFailureException("write authorization failed for epoch " + epoch, exception);
        }
    }

    /** Records that the gated write reached the storage commit successfully. */
    public static void committed(CommitGate gate) {
        finishProbeGate(gate, CommitOutcome.COMMITTED);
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

    /** Releases a blocked gated write and atomically disarms the gate. */
    public static void releaseProbeGate() {
        CommitGate gate = PROBE_GATE.getAndSet(null);
        if (gate != null) {
            gate.release();
        }
    }

    /** Atomically removes a gate that will never be observed by its write. */
    public static void abandonProbeGate(CommitGate gate) {
        if (gate == null) {
            return;
        }
        if (PROBE_GATE.compareAndSet(gate, null)) {
            gate.release();
            gate.outcome().completeExceptionally(new IllegalStateException("checkpoint commit gate was abandoned"));
        }
    }

    private static CommitGate awaitProbeGate(String worldName, int chunkX, int chunkZ, long epoch) {
        CommitGate gate = PROBE_GATE.get();
        if (gate == null || !gate.matches(worldName, chunkX, chunkZ, epoch)) {
            return null;
        }
        gate.entered().countDown();
        try {
            if (!gate.releaseLatch().await(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                AUTHORIZATION_FAILURES.incrementAndGet();
                finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED);
                throw new AuthorizationFailureException("timed out waiting for the checkpoint commit gate");
            }
            return gate;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            AUTHORIZATION_FAILURES.incrementAndGet();
            finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED);
            throw new AuthorizationFailureException("interrupted at the checkpoint commit gate", exception);
        }
    }

    private static void finishProbeGate(CommitGate gate, CommitOutcome outcome) {
        if (gate == null) {
            return;
        }
        // The write keeps its own gate reference, so completing the outcome is safe even when
        // releaseProbeGate() already disarmed the shared slot.
        PROBE_GATE.compareAndSet(gate, null);
        gate.outcome().complete(outcome);
    }

    public static void clear() {
        EPOCHS.clear();
        AUTHORIZERS.clear();
        CommitGate gate = PROBE_GATE.getAndSet(null);
        if (gate != null) {
            gate.release();
            gate.outcome().completeExceptionally(new IllegalStateException("checkpoint commit gate was cleared"));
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
        private final String world;
        private final int chunkX;
        private final int chunkZ;
        private final long epoch;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final CompletableFuture<CommitOutcome> outcome = new CompletableFuture<>();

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

        private boolean matches(String world, int chunkX, int chunkZ, long epoch) {
            return this.world.equals(world) && this.chunkX == chunkX && this.chunkZ == chunkZ && this.epoch == epoch;
        }
    }

    /** Non-stale authorization failure. The write must not be treated as discarded stale data. */
    public static final class AuthorizationFailureException extends IllegalStateException {
        public AuthorizationFailureException(String message) {
            super(message);
        }

        public AuthorizationFailureException(String message, Throwable cause) {
            super(message, cause);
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
