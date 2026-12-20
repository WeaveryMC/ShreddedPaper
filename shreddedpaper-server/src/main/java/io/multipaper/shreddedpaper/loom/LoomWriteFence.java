package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * JVM-local write epochs plus explicitly region-scoped commit authorization (a local lease
 * check for the online path, a remote authority RPC for probe and migration paths).
 *
 * <p>Local epoch consistency is checked for every captured write. A positive epoch means the
 * Region is fenced and therefore requires a registered Region-scoped authorizer: a positive-epoch
 * write with no authorizer fails closed as {@link AuthorizationFailureException} instead of
 * committing locally. An epoch-0 write that reaches a Region with a registered authorizer is a
 * fail-closed error too; it must never bypass the authorization that was installed for that
 * Region.</p>
 *
 * <p>Closing a Region ({@link #closeRegion(String, int, int)}) removes its authorizer and marks
 * its local fence closed. Queued writes, including writes that captured epoch 0 before the fence
 * existed, then fail closed until {@link #activate(String, int, int, long)} installs a new epoch.
 * This is what keeps an ownership loss from silently downgrading a queued write to a local-only
 * commit.</p>
 *
 * <p>A commit is fenced by the Region's read/write lock. {@link #beginCommit} takes the read lock
 * after any probe-gate wait and validates the captured epoch while holding it; the returned
 * {@link CommitGuard} keeps that lock until the storage write and its outcome are complete.
 * {@link #activate} takes the write lock, so activation waits for in-flight commits and every
 * later commit observes the advanced epoch. The lock order is: probe gate (never under a fence
 * lock), then the Region read lock, then the Region write lock only when no read lock is held.
 * A thread holding a commit guard must never call {@code activate} for the same Region.</p>
 */
public final class LoomWriteFence {
    private static final long PROBE_TIMEOUT_SECONDS = 30L;
    private static final long OUTSIDE_TICK_FOOTPRINT = -1L;

    private static final LoomEpochTable EPOCHS = new LoomEpochTable();
    private static final ConcurrentHashMap<RegionKey, AuthorizerRegistration> AUTHORIZERS = new ConcurrentHashMap<>();
    private static final CommitAuthorizer LOCAL_PROBE_AUTHORIZER = (world, chunkX, chunkZ, epoch) -> { };
    private static final AtomicLong DISCARDED_WRITES = new AtomicLong();
    private static final AtomicLong AUTHORIZATION_FAILURES = new AtomicLong();
    private static final AtomicReference<CommitGate> PROBE_GATE = new AtomicReference<>();
    private static final ThreadLocal<Long> PROBE_WRITE_EPOCH = new ThreadLocal<>();
    private static final ThreadLocal<TickEpochBinding> TICK_WRITE_EPOCHS = new ThreadLocal<>();

    private LoomWriteFence() {
    }

    /**
     * Advances a Region epoch under its write fence.
     *
     * <p>Any commit that already holds the read fence finishes its storage write and records its
     * outcome before this returns. Commits that start afterwards observe the advanced epoch.</p>
     */
    public static long activate(ServerLevel world, RegionPos region, long epoch) {
        return activate(WorldUtil.getWorldName(world), region, epoch);
    }

    /** Version-independent activation used by the tick path before it takes any Minecraft lock. */
    public static long activate(String worldName, RegionPos region, long epoch) {
        return activate(worldName, region.x, region.z, epoch);
    }

    public static long activate(String worldName, int regionX, int regionZ, long epoch) {
        return EPOCHS.activate(worldName, regionX, regionZ, epoch);
    }

    /**
     * Installs a shared-authority authorizer and activates its epoch under one Region write fence.
     * The authorizer itself performs no RPC until a later commit boundary.
     */
    public static long armRegion(String worldName, int regionX, int regionZ, long epoch, CommitAuthorizer authorizer) {
        return armShared(worldName, regionX, regionZ, epoch, -1, authorizer, null, authorizer);
    }

    /**
     * Arms a runtime-owned authorizer only if no close happened since {@code expectedGeneration}.
     * {@code precondition} runs under the Region write fence before any state is published, so the
     * caller can revalidate the exact lease without a check-then-arm race.
     */
    public static long armSharedRegion(String worldName, int regionX, int regionZ, long epoch,
                                       long expectedGeneration, Object owner, Runnable precondition,
                                       CommitAuthorizer authorizer) {
        if (expectedGeneration < 0) {
            throw new IllegalArgumentException("a non-negative expected fence generation is required");
        }
        return armShared(worldName, regionX, regionZ, epoch, expectedGeneration, owner, precondition, authorizer);
    }

    private static long armShared(String worldName, int regionX, int regionZ, long epoch,
                                  long expectedGeneration, Object owner, Runnable precondition,
                                  CommitAuthorizer authorizer) {
        if (authorizer == null || owner == null) {
            throw new IllegalArgumentException("authorizer and owner are required");
        }
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        Runnable install = () -> {
            if (precondition != null) {
                precondition.run();
            }
            AUTHORIZERS.put(key, new AuthorizerRegistration(authorizer, AuthorizerKind.SHARED_AUTHORITY, owner));
        };
        if (expectedGeneration < 0) {
            return EPOCHS.arm(worldName, regionX, regionZ, epoch, install);
        }
        return EPOCHS.arm(worldName, regionX, regionZ, epoch, expectedGeneration, install);
    }

    /** Arms the explicitly local-only checkpoint probe without replacing a shared/closed fence. */
    public static long armLocalProbeRegion(String worldName, int regionX, int regionZ, long epoch) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        return EPOCHS.arm(worldName, regionX, regionZ, epoch, () -> {
            if (EPOCHS.isClosed(worldName, regionX, regionZ)) {
                throw new LoomEpochTable.RegionClosedException("local probe cannot reopen a closed Region fence");
            }
            AuthorizerRegistration current = AUTHORIZERS.get(key);
            long currentEpoch = EPOCHS.current(worldName, regionX, regionZ);
            if ((currentEpoch > 0 && (current == null || current.kind() != AuthorizerKind.LOCAL_PROBE))
                    || (current != null && current.kind() != AuthorizerKind.LOCAL_PROBE)) {
                throw new IllegalStateException("local probe cannot replace a shared or unauthenticated Region fence");
            }
            AUTHORIZERS.put(key, new AuthorizerRegistration(
                    LOCAL_PROBE_AUTHORIZER, AuthorizerKind.LOCAL_PROBE, LOCAL_PROBE_AUTHORIZER));
        });
    }

    /** Activates an already installed shared authorizer without reopening a closed Region. */
    public static long activateSharedRegion(String worldName, int regionX, int regionZ, long epoch) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        return EPOCHS.arm(worldName, regionX, regionZ, epoch, () -> {
            AuthorizerRegistration current = AUTHORIZERS.get(key);
            if (EPOCHS.isClosed(worldName, regionX, regionZ)
                    || current == null || current.kind() != AuthorizerKind.SHARED_AUTHORITY) {
                throw new IllegalStateException("shared restore requires an open, armed Region authorizer");
            }
        });
    }

    /** Activates an existing local-probe authorizer without reopening or replacing a shared fence. */
    public static long activateLocalProbeRegion(String worldName, int regionX, int regionZ, long epoch) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        return EPOCHS.arm(worldName, regionX, regionZ, epoch, () -> {
            AuthorizerRegistration current = AUTHORIZERS.get(key);
            if (EPOCHS.isClosed(worldName, regionX, regionZ)
                    || current == null || current.kind() != AuthorizerKind.LOCAL_PROBE) {
                throw new IllegalStateException("local restore requires an open local-probe Region fence");
            }
        });
    }

    public static long fenceGeneration(String worldName, int regionX, int regionZ) {
        return EPOCHS.generation(worldName, regionX, regionZ);
    }

    public static long currentEpoch(String worldName, int regionX, int regionZ) {
        return EPOCHS.current(worldName, regionX, regionZ);
    }

    public static long currentEpoch(ServerLevel world, int regionX, int regionZ) {
        return currentEpoch(WorldUtil.getWorldName(world), regionX, regionZ);
    }

    public static boolean isClosed(String worldName, int regionX, int regionZ) {
        return EPOCHS.isClosed(worldName, regionX, regionZ);
    }

    public static long capture(ServerLevel world, int chunkX, int chunkZ) {
        return capture(WorldUtil.getWorldName(world), chunkX, chunkZ);
    }

    /** Version-independent capture entry shared by Moonrise and focused tick-epoch tests. */
    static long capture(String worldName, int chunkX, int chunkZ) {
        Long probeEpoch = PROBE_WRITE_EPOCH.get();
        if (probeEpoch != null) {
            return probeEpoch;
        }
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        TickEpochBinding tickBinding = TICK_WRITE_EPOCHS.get();
        if (tickBinding != null && tickBinding.worldName().equals(worldName)) {
            Long admittedEpoch = tickBinding.epochs().get(new RegionKey(worldName, region.x, region.z));
            // Do not throw out of Moonrise.scheduleSave: the tagged write must reach the normal
            // commit failure path, which retains its data and reports AUTHORIZATION_FAILED.
            return admittedEpoch == null ? OUTSIDE_TICK_FOOTPRINT : admittedEpoch;
        }
        // A cross-dimension save on this thread is unrelated to the current tick's world scope.
        // Its own fence/epoch state decides whether it is allowed; this tick cannot pin it.
        return EPOCHS.current(worldName, region.x, region.z);
    }

    /** Pins the exact admitted epoch of every locked Region for the duration of one tick body. */
    public static TickEpochScope bindTickEpochs(String worldName, Map<RegionPos, Long> admittedEpochs) {
        if (admittedEpochs.isEmpty()) {
            throw new IllegalArgumentException("a tick epoch footprint is required");
        }
        Map<RegionKey, Long> bindings = new HashMap<>();
        for (Map.Entry<RegionPos, Long> entry : admittedEpochs.entrySet()) {
            RegionPos region = entry.getKey();
            long epoch = entry.getValue();
            if (epoch <= 0) {
                throw new IllegalArgumentException("tick epochs must be positive");
            }
            bindings.put(new RegionKey(worldName, region.x, region.z), epoch);
        }
        TickEpochBinding previous = TICK_WRITE_EPOCHS.get();
        TICK_WRITE_EPOCHS.set(new TickEpochBinding(worldName, Map.copyOf(bindings)));
        return new TickEpochScope(previous);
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
        registerAuthorizer(WorldUtil.getWorldName(world), region, authorizer);
    }

    /** Region-scoped authorizer registration used by the tick path without a {@link ServerLevel}. */
    public static void registerAuthorizer(String worldName, RegionPos region, CommitAuthorizer authorizer) {
        registerAuthorizer(worldName, region.x, region.z, authorizer);
    }

    public static void registerAuthorizer(String worldName, int regionX, int regionZ, CommitAuthorizer authorizer) {
        if (authorizer == null) {
            throw new IllegalArgumentException("authorizer is required");
        }
        AUTHORIZERS.put(new RegionKey(worldName, regionX, regionZ),
                new AuthorizerRegistration(authorizer, AuthorizerKind.SHARED_AUTHORITY, authorizer));
    }

    /** Test-only corruption seam for proving that a positive epoch without an authorizer fails. */
    static void unregisterAuthorizerForTesting(String worldName, int regionX, int regionZ) {
        AUTHORIZERS.remove(new RegionKey(worldName, regionX, regionZ));
    }

    public static boolean hasAuthorizer(ServerLevel world, RegionPos region) {
        return hasAuthorizer(WorldUtil.getWorldName(world), region);
    }

    public static boolean hasAuthorizer(String worldName, RegionPos region) {
        return hasAuthorizer(worldName, region.x, region.z);
    }

    public static boolean hasAuthorizer(String worldName, int regionX, int regionZ) {
        return AUTHORIZERS.containsKey(new RegionKey(worldName, regionX, regionZ));
    }

    public static boolean hasSharedAuthorizer(String worldName, int regionX, int regionZ) {
        AuthorizerRegistration current = AUTHORIZERS.get(new RegionKey(worldName, regionX, regionZ));
        return current != null && current.kind() == AuthorizerKind.SHARED_AUTHORITY;
    }

    /** True only for the exact runtime/owner identity that installed the shared authorizer. */
    public static boolean hasSharedAuthorizer(String worldName, int regionX, int regionZ, Object owner) {
        AuthorizerRegistration current = AUTHORIZERS.get(new RegionKey(worldName, regionX, regionZ));
        return current != null && current.kind() == AuthorizerKind.SHARED_AUTHORITY && current.owner() == owner;
    }

    /**
     * Fences a Region closed after an ownership loss: every queued write, including an epoch-0
     * write captured before any activation, fails closed until a new epoch is activated.
     *
     * <p>Authorizer removal and closing happen under the same Region write fence. Removing the
     * authorizer first would let a positive-epoch commit acquire its read fence in between and
     * take the no-authorizer path, so both steps are published atomically instead. Closing is
     * monotonic with respect to activation: a concurrent
     * {@link #armRegion(String, int, int, long, CommitAuthorizer)} that wins afterwards
     * legitimately reopens the Region.</p>
     */
    public static void closeRegion(ServerLevel world, RegionPos region) {
        closeRegion(WorldUtil.getWorldName(world), region);
    }

    public static void closeRegion(String worldName, RegionPos region) {
        closeRegion(worldName, region.x, region.z);
    }

    public static void closeRegion(String worldName, int regionX, int regionZ) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        EPOCHS.close(worldName, regionX, regionZ, () -> AUTHORIZERS.remove(key));
    }

    /** Closes only the exact runtime-owned epoch; newer/foreign fences are left untouched. */
    public static boolean closeSharedRegionIfCurrent(String worldName, int regionX, int regionZ,
                                                     long expectedEpoch, Object owner) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        AtomicReference<AuthorizerRegistration> expectedRegistration = new AtomicReference<>();
        return EPOCHS.closeIf(worldName, regionX, regionZ, expectedEpoch, () -> {
            AuthorizerRegistration current = AUTHORIZERS.get(key);
            if (current == null || current.kind() != AuthorizerKind.SHARED_AUTHORITY || current.owner() != owner) {
                return false;
            }
            expectedRegistration.set(current);
            return true;
        }, () -> AUTHORIZERS.remove(key, expectedRegistration.get()));
    }

    /**
     * Returns an isolated snapshot Region to ordinary unfenced writes after its controlled writes
     * have drained. Only the exact epoch and authorizer owner can perform this transition.
     */
    public static boolean disarmSharedRegionIfCurrent(String worldName, int regionX, int regionZ,
                                                       long expectedEpoch, Object owner) {
        RegionKey key = new RegionKey(worldName, regionX, regionZ);
        AtomicReference<AuthorizerRegistration> expectedRegistration = new AtomicReference<>();
        return EPOCHS.disarmIf(worldName, regionX, regionZ, expectedEpoch, () -> {
            AuthorizerRegistration current = AUTHORIZERS.get(key);
            if (current == null || current.kind() != AuthorizerKind.SHARED_AUTHORITY || current.owner() != owner) {
                return false;
            }
            expectedRegistration.set(current);
            return true;
        }, () -> AUTHORIZERS.remove(key, expectedRegistration.get()));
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
                    || EPOCHS.isClosed(worldName, region.x, region.z)
                    || AUTHORIZERS.containsKey(new RegionKey(worldName, region.x, region.z));
        } catch (RuntimeException exception) {
            // A metadata failure must not make a storage failure look like a successful write.
            return true;
        }
    }

    /**
     * Called only at the actual storage commit boundary.
     *
     * <p>The probe gate is awaited before this method takes the Region read lock, so a gated
     * write cannot deadlock an activation that is waiting for the write lock. Once the gate is
     * released, the read lock is acquired and the local epoch is validated atomically with
     * respect to {@link #activate}. Finally, the Region-scoped authorizer is consulted while
     * the read lock is held. The online runtime installs a local lease-table check (no RPC);
     * probe and migration paths may install a remote authorizer whose RPC is bounded by its own
     * timeout. In both cases the storage commit separately revalidates the lease and epoch at
     * the shared authority before admitting the write.</p>
     *
     * <p>The returned guard owns the read lock and must be closed on every path. A guard is
     * never returned when this method throws; failures release the lock internally.</p>
     *
     * <p>Only a gRPC {@code FAILED_PRECONDITION} from the shared authority (or an epoch mismatch
     * in the local fence) is a stale write. Identity/permission/malformed responses,
     * UNAVAILABLE/DEADLINE, a local lease mismatch and gate timeouts are authorization failures
     * and must not delete data as if the epoch were stale. A missing Region authorizer for a
     * positive epoch is also an authorization failure.</p>
     *
     * @return a guard holding the Region read lock and the optional consumed probe gate
     */
    public static CommitGuard beginCommit(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        return beginCommit(WorldUtil.getWorldName(world), chunkX, chunkZ, epoch);
    }

    /** Version-independent commit entry shared by the Moonrise hook and focused fencing tests. */
    static CommitGuard beginCommit(String worldName, int chunkX, int chunkZ, long epoch) {
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        CommitGate gate = awaitProbeGate(worldName, chunkX, chunkZ, epoch);
        if (epoch < 0) {
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "tick attempted to write outside its admitted Region footprint", null, "UNFENCED_WRITE");
            recordAuthorizationFailure(gate, failure.status(), failure.getMessage());
            throw failure;
        }

        final LoomEpochTable.ReadFence readFence;
        try {
            readFence = EPOCHS.acquireRead(worldName, region.x, region.z, epoch);
        } catch (LoomEpochTable.StaleWriteException exception) {
            recordStale(gate);
            throw exception;
        } catch (LoomEpochTable.RegionClosedException exception) {
            // Ownership was lost or the runtime shut down. Retain the queued data and fail the
            // write instead of discarding it as a superseded epoch.
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "write epoch " + epoch + " reached a closed Region fence", exception, "REGION_CLOSED");
            recordAuthorizationFailure(gate, failure.status(), failure.getMessage());
            throw failure;
        } catch (LoomEpochTable.UnfencedWriteException exception) {
            // The write was captured before the Region was fenced. Fail it closed and retain the
            // data instead of letting it bypass authorization or dropping it as stale.
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "untagged write reached a Region that is now fenced", exception, "UNFENCED_WRITE");
            recordAuthorizationFailure(gate, failure.status(), failure.getMessage());
            throw failure;
        } catch (RuntimeException exception) {
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "write authorization failed for epoch " + epoch, exception, "LOCAL");
            recordAuthorizationFailure(gate, failure.status(), failure.getMessage());
            throw failure;
        }

        CommitGuard guard = new CommitGuard(readFence, gate);
        boolean handedOff = false;
        try {
            if (epoch <= 0) {
                // acquireRead just proved the local epoch is still 0. A Region can nevertheless be
                // fenced by an authorizer that was registered before its activation (the migration
                // target path does exactly that). Allowing this write would silently bypass the
                // authorization, so an untagged write in such a Region fails closed.
                if (AUTHORIZERS.containsKey(new RegionKey(worldName, region.x, region.z))) {
                    throw new AuthorizationFailureException(
                            "epoch-0 write reached a Region with a registered authorizer; refusing to bypass authorization",
                            null, "UNFENCED_WRITE");
                }
                // An untagged Region without any fence is local-only by definition, but the read
                // lock still orders this write against a later activation.
                handedOff = true;
                return guard;
            }
            AuthorizerRegistration registration = AUTHORIZERS.get(new RegionKey(worldName, region.x, region.z));
            if (registration == null) {
                // A positive local epoch means the Region is fenced. Committing locally without
                // the authorizer would silently bypass authorization (for example if an
                // authorizer were removed before the Region was closed), so this fails closed
                // and retains the queued data.
                throw new AuthorizationFailureException(
                        "no Region authorizer is installed for write epoch " + epoch
                                + "; refusing a local-only commit",
                        null, "NO_AUTHORIZER");
            }
            try {
                registration.authorizer().authorize(worldName, chunkX, chunkZ, epoch);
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
            handedOff = true;
            return guard;
        } catch (LoomEpochTable.StaleWriteException exception) {
            guard.stale();
            throw exception;
        } catch (AuthorizationFailureException exception) {
            guard.authorizationFailed(exception.status(), exception.getMessage());
            throw exception;
        } catch (RuntimeException exception) {
            AuthorizationFailureException failure = new AuthorizationFailureException(
                    "write authorization failed for epoch " + epoch, exception, "LOCAL");
            guard.authorizationFailed(failure.status(), failure.getMessage());
            throw failure;
        } finally {
            if (!handedOff) {
                guard.close();
            }
        }
    }

    /** Records a stale rejection of the epoch check performed under the commit read fence. */
    private static void recordStale(CommitGate gate) {
        DISCARDED_WRITES.incrementAndGet();
        finishProbeGate(gate, CommitOutcome.STALE_DISCARDED);
    }

    private static void recordAuthorizationFailure(CommitGate gate, String status, String detail) {
        AUTHORIZATION_FAILURES.incrementAndGet();
        finishProbeGate(gate, CommitOutcome.AUTHORIZATION_FAILED, status, detail);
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

    /**
     * Releases the outstanding checkpoint probe gate. This deliberately does not touch Region
     * epochs or authorizers: removing an authorizer globally would let a positive-epoch commit
     * fall through to a local-only commit after an ownership loss or shutdown. Region lifecycle
     * owners remove an authorizer and close the Region together through
     * {@link #closeRegion(String, int, int)}. Direct unregistration leaves the positive epoch in
     * place, so subsequent commits still fail closed with {@code NO_AUTHORIZER}.
     */
    public static void clear() {
        CommitGate gate = PROBE_GATE.getAndSet(null);
        if (gate != null) {
            gate.release();
            gate.abandonIfUnclaimed("checkpoint commit gate was cleared");
        }
    }

    /** Test seam: the shared epoch table, used to assert fence and authorizer atomicity. */
    static LoomEpochTable epochTableForTesting() {
        return EPOCHS;
    }

    private record TickEpochBinding(String worldName, Map<RegionKey, Long> epochs) {
    }

    /** Thread-owned, LIFO scope for the epochs admitted by one ordinary Region tick. */
    public static final class TickEpochScope implements AutoCloseable {
        private final TickEpochBinding previous;
        private final AtomicBoolean closed = new AtomicBoolean();

        private TickEpochScope(TickEpochBinding previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            if (this.closed.compareAndSet(false, true)) {
                if (this.previous == null) {
                    TICK_WRITE_EPOCHS.remove();
                } else {
                    TICK_WRITE_EPOCHS.set(this.previous);
                }
            }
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

    /**
     * Owns one commit's Region read fence and its optional probe gate.
     *
     * <p>Exactly one outcome is recorded. {@link #close()} always releases the read lock, and
     * settles the gate as {@link CommitOutcome#IO_FAILED} if the caller did not record an
     * explicit outcome. This makes try-with-resources safe on early returns, storage failures
     * and superseded writes without double-counting stale discards.</p>
     *
     * <p>The guard must be closed by the thread that opened it; the underlying reentrant read
     * lock is thread-owned. The Moonrise I/O task opens and closes the guard on the same task
     * thread, including all stale, authorization, I/O and superseded-write paths.</p>
     */
    public static final class CommitGuard implements AutoCloseable {
        private final LoomEpochTable.ReadFence readFence;
        private final CommitGate gate;
        private final AtomicReference<CommitOutcome> outcome = new AtomicReference<>();
        private final AtomicBoolean closed = new AtomicBoolean();

        private CommitGuard(LoomEpochTable.ReadFence readFence, CommitGate gate) {
            if (readFence == null) {
                throw new IllegalArgumentException("commit read fence is required");
            }
            this.readFence = readFence;
            this.gate = gate;
        }

        /** The claimed probe gate, or {@code null} for an ordinary write. */
        public CommitGate gate() {
            return this.gate;
        }

        /** Records that the storage commit succeeded. */
        public void committed() {
            settle(CommitOutcome.COMMITTED);
        }

        /** Records one stale discard; repeated calls never increment the metric twice. */
        public void stale() {
            if (this.outcome.compareAndSet(null, CommitOutcome.STALE_DISCARDED)) {
                DISCARDED_WRITES.incrementAndGet();
                finishProbeGate(this.gate, CommitOutcome.STALE_DISCARDED);
            }
        }

        /** Records an ordinary storage-layer failure, never a stale discard. */
        public void ioFailed() {
            settle(CommitOutcome.IO_FAILED);
        }

        private void authorizationFailed(String status, String detail) {
            if (this.outcome.compareAndSet(null, CommitOutcome.AUTHORIZATION_FAILED)) {
                recordAuthorizationFailure(this.gate, status, detail);
            }
        }

        private void settle(CommitOutcome result) {
            if (this.outcome.compareAndSet(null, result)) {
                finishProbeGate(this.gate, result);
            }
        }

        @Override
        public void close() {
            if (this.closed.compareAndSet(false, true)) {
                try {
                    // A guard that was never told the storage outcome must not look committed.
                    settle(CommitOutcome.IO_FAILED);
                } finally {
                    this.readFence.close();
                }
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

    private enum AuthorizerKind {
        SHARED_AUTHORITY,
        LOCAL_PROBE
    }

    /** Identity comparison is intentional: runtime ownership is not an arbitrary equals() match. */
    private record AuthorizerRegistration(CommitAuthorizer authorizer, AuthorizerKind kind, Object owner) {
    }

    private record RegionKey(String world, int regionX, int regionZ) {
        private RegionKey {
            if (world == null || world.isBlank()) {
                throw new IllegalArgumentException("world is required");
            }
        }
    }
}
