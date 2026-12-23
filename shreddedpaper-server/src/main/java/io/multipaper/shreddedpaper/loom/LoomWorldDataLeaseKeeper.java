package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import org.slf4j.Logger;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Holds and renews the WorldData spawn-Region anchor lease for one world key.
 *
 * <p>The Region authority deliberately does not extend an existing grant on a repeated
 * {@code Acquire}; it only extends on {@code Renew}. This keeper therefore acquires once,
 * renews before expiry on a daemon heartbeat, and adopts the grant into the JVM Region lease table
 * when that runtime is present. An unexpired previous owner's grant is only fenced with
 * {@code ForceHandoff} when {@code Acquire} returns FAILED_PRECONDITION or ABORTED; the Loom
 * authority authorizes that call only when the coordinator placement designates this node as the
 * anchor owner. Any other failure (or a failed handoff) marks the keeper fenced and fails closed
 * until the authority grants a new lease.</p>
 */
final class LoomWorldDataLeaseKeeper implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();

    private final LoomWorldData.Settings settings;
    private final RegionId anchor;
    private final Clock clock;
    private final RegionControlClient client;
    private final ScheduledExecutorService scheduler;
    private Lease current;
    private boolean closed;
    private long lostCount;

    LoomWorldDataLeaseKeeper(LoomWorldData.Settings settings, Clock clock, boolean startScheduler) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.anchor = new RegionId(settings.world(), 0, 0);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.client = new RegionControlClient(settings.sidecarAddress(), settings.nodeId(),
                settings.leaseDuration(), settings.timeout());
        if (startScheduler) {
            this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "LoomWorldData-anchor-lease");
                thread.setDaemon(true);
                return thread;
            });
            long interval = Math.max(1L, settings.renewalInterval().toMillis());
            this.scheduler.scheduleWithFixedDelay(this::renewDue, interval, interval, TimeUnit.MILLISECONDS);
        } else {
            this.scheduler = null;
        }
    }

    /**
     * Returns a currently valid anchor lease, refreshing it through the authority only when it is
     * missing, expired, or inside the renewal margin. A valid grant is not locally extended:
     * the fast path only reuses the exact expiry previously granted by the authority.
     */
    synchronized Lease ensureFresh() {
        if (this.closed) {
            throw new IllegalStateException("WorldData anchor lease keeper is closed");
        }
        final Instant now = this.clock.instant();
        final Lease cached = this.current;
        if (isFresh(cached, now)) {
            return cached;
        }
        if (hasValidCurrent(now)) {
            // Still valid but too close to expiry to hand to an operation: renew the existing
            // grant instead of acquiring again. The synchronized method is the single-flight
            // gate; waiters re-check the refreshed current lease on entry.
            return renewAndInstall(cached);
        }
        // No usable lease (first use, expired, lost, or wrong owner): acquire then refresh.
        final Lease acquired = acquireAnchor();
        try {
            requireCurrent(acquired);
        } catch (RuntimeException failure) {
            markLost("lease_not_writable", acquired.epoch(), failure.getMessage());
            throw failure;
        }
        return renewAndInstall(acquired);
    }

    private Lease renewAndInstall(final Lease lease) {
        final Lease renewed;
        try {
            renewed = this.client.renew(this.anchor, lease.epoch());
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isTransient(code) && hasValidCurrent(this.clock.instant())) {
                LOGGER.warn("LOOM_WORLD_DATA_ANCHOR_OPERATION_RETRY world={} epoch={} operation=renew code={} expiry={}",
                        this.settings.world(), lease.epoch(), code, this.current.expiresAt());
            } else {
                markLost("renew_failed", lease.epoch(), code + " " + failure.getMessage());
            }
            throw failure;
        } catch (RuntimeException failure) {
            markLost("renew_failed", lease.epoch(), failure.toString());
            throw failure;
        }
        try {
            requireCurrent(renewed);
            if (renewed.epoch() != lease.epoch()) {
                throw new IllegalStateException("WorldData anchor epoch changed during renewal: expected="
                        + lease.epoch() + " renewed=" + renewed.epoch());
            }
        } catch (RuntimeException failure) {
            markLost("renew_invalid", lease.epoch(), failure.getMessage());
            throw failure;
        }
        this.current = renewed;
        adoptIntoRuntime(renewed);
        return renewed;
    }

    /** True only when the authority-granted lease still has a safe margin before expiry. */
    private boolean isFresh(final Lease lease, final Instant now) {
        return lease != null && lease.epoch() > 0L && this.settings.nodeId().equals(lease.owner())
                && lease.state() == Lease.State.LEADER
                && lease.expiresAt().isAfter(now.plus(this.settings.renewalMargin()));
    }

    /**
     * Acquires the anchor. When the active placement already designates this node but the
     * previous owner's lease has not expired yet (for example immediately after failover),
     * the authority rejects Acquire with FAILED_PRECONDITION; the placement owner is then
     * allowed to fence that stale grant with ForceHandoff. The authority enforces placement
     * ownership on ForceHandoff, so this never steals an anchor that still belongs to another node.
     */
    private Lease acquireAnchor() {
        try {
            return this.client.acquire(this.anchor);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (code != Status.Code.FAILED_PRECONDITION && code != Status.Code.ABORTED) {
                if (isTransient(code) && hasValidCurrent(this.clock.instant())) {
                    LOGGER.warn("LOOM_WORLD_DATA_ANCHOR_OPERATION_RETRY world={} epoch={} operation=acquire code={} expiry={}",
                            this.settings.world(), currentEpoch(), code, this.current.expiresAt());
                } else {
                    markLost("acquire_failed", currentEpoch(), code + " " + failure.getMessage());
                }
                throw failure;
            }
            final Lease handedOff;
            try {
                handedOff = this.client.forceHandoff(this.anchor);
            } catch (StatusRuntimeException handoffFailure) {
                markLost("acquire_failed", currentEpoch(), code + " " + failure.getMessage()
                        + "; force_handoff_failed: " + handoffFailure.getStatus().getCode() + " "
                        + handoffFailure.getMessage());
                throw failure;
            } catch (RuntimeException handoffFailure) {
                markLost("acquire_failed", currentEpoch(), failure.toString());
                throw failure;
            }
            LOGGER.info("LOOM_WORLD_DATA_ANCHOR_FORCE_HANDOFF world={} epoch={} owner={}",
                    this.settings.world(), handedOff.epoch(), handedOff.owner());
            return handedOff;
        } catch (RuntimeException failure) {
            markLost("acquire_failed", currentEpoch(), failure.toString());
            throw failure;
        }
    }

    /** Background heartbeat: renew shortly before expiry and fail closed when ownership is lost. */
    synchronized void renewDue() {
        if (this.closed) {
            return;
        }
        final Lease lease = this.current;
        if (lease == null) {
            return;
        }
        final Instant now = this.clock.instant();
        if (lease.expiresAt().isAfter(now.plus(this.settings.renewalMargin()))) {
            return;
        }
        try {
            final Lease renewed = this.client.renew(this.anchor, lease.epoch());
            requireCurrent(renewed);
            if (renewed.epoch() != lease.epoch()) {
                throw new IllegalStateException("authority changed the anchor epoch during renewal: expected="
                        + lease.epoch() + " actual=" + renewed.epoch());
            }
            this.current = renewed;
            adoptIntoRuntime(renewed);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isTransient(code) && lease.expiresAt().isAfter(now)) {
                LOGGER.warn("LOOM_WORLD_DATA_ANCHOR_RENEW_RETRY world={} epoch={} code={} expiry={}",
                        this.settings.world(), lease.epoch(), code, lease.expiresAt());
                return;
            }
            markLost("renew_failed", lease.epoch(), code + " " + failure.getMessage());
        } catch (RuntimeException failure) {
            markLost("renew_invalid", lease.epoch(), failure.toString());
        }
    }

    synchronized Lease current() {
        return this.current;
    }

    String world() {
        return this.settings.world();
    }

    synchronized Lease currentLease() {
        return this.current;
    }

    synchronized long lostCount() {
        return this.lostCount;
    }

    synchronized long lostCountForTests() {
        return this.lostCount;
    }

    private void requireCurrent(Lease lease) {
        final Instant now = this.clock.instant();
        if (lease == null) {
            throw new IllegalStateException("WorldData anchor lease response is null");
        }
        if (lease.epoch() <= 0L) {
            throw new IllegalStateException("WorldData anchor lease has invalid epoch " + lease.epoch());
        }
        if (!this.settings.nodeId().equals(lease.owner())) {
            throw new IllegalStateException("WorldData anchor lease owner is " + lease.owner()
                    + " not " + this.settings.nodeId());
        }
        if (lease.state() != Lease.State.LEADER) {
            throw new IllegalStateException("WorldData anchor lease state is " + lease.state());
        }
        if (!lease.expiresAt().isAfter(now)) {
            throw new IllegalStateException("WorldData anchor lease expired at " + lease.expiresAt()
                    + " now=" + now);
        }
    }

    private long currentEpoch() {
        return this.current == null ? 0L : this.current.epoch();
    }

    private boolean hasValidCurrent(final Instant now) {
        final Lease lease = this.current;
        return lease != null && lease.epoch() > 0L && this.settings.nodeId().equals(lease.owner())
                && lease.state() == Lease.State.LEADER && lease.expiresAt().isAfter(now);
    }

    private void markLost(String reason, long epoch, String detail) {
        this.current = null;
        this.lostCount++;
        LOGGER.error("LOOM_WORLD_DATA_ANCHOR_LOST world={} epoch={} reason={} error={} lost={}",
                this.settings.world(), epoch, reason, detail, this.lostCount);
    }

    private void adoptIntoRuntime(Lease lease) {
        final LoomRegionRuntime runtime = LoomRegionRuntime.get();
        if (runtime == null) {
            return;
        }
        try {
            runtime.adoptStartupLease(this.anchor, lease);
        } catch (RuntimeException failure) {
            // The standalone keeper still renews its own lease; runtime adoption is an extra
            // defense-in-depth path for runtime-enabled deployments.
            LOGGER.warn("LOOM_WORLD_DATA_ANCHOR_ADOPT_FAILED world={} epoch={} error={}",
                    this.settings.world(), lease.epoch(), failure.toString());
        }
    }

    private static boolean isTransient(Status.Code code) {
        return code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.UNKNOWN || code == Status.Code.CANCELLED;
    }

    @Override
    public synchronized void close() {
        if (this.closed) {
            return;
        }
        this.closed = true;
        this.current = null;
        if (this.scheduler != null) {
            this.scheduler.shutdownNow();
        }
        this.client.close();
    }
}
