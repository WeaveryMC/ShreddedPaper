package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.LeaseCoordinator;
import mc.weavery.loom.region.LeaseTable;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.TickLeaseGate;
import org.slf4j.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Version-specific Minecraft wiring for the version-independent Loom client. */
public final class LoomRegionRuntime implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static volatile LoomRegionRuntime instance;

    private final LeaseTable leases;
    private final LeaseCoordinator coordinator;
    private final TickLeaseGate gate;
    private final RegionOwnership ownership;
    private final String nodeId;
    /** Lease epoch each locked Region's local write fence was armed with. */
    private final ConcurrentHashMap<RegionId, Long> armedLeaseEpochs = new ConcurrentHashMap<>();
    private volatile boolean closed;
    private boolean gameplayAdmissionStarted;

    public static void initialize(ShreddedPaperConfiguration.Loom config) {
        if (!config.enabled) {
            return;
        }
        if (instance != null) {
            throw new IllegalStateException("Loom Region runtime is already initialized");
        }
        if (config.nodeId == null || config.nodeId.isBlank()) {
            throw new IllegalArgumentException("loom.node-id is required when Loom is enabled");
        }
        RegionOwnership ownership = RegionOwnership.parse(config.ownedRegions);
        RegionControlClient client = new RegionControlClient(config.sidecarAddress, config.nodeId,
                Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis));
        LeaseTable leases = new LeaseTable(config.nodeId, Duration.ofMillis(config.tickSafetyMarginMillis));
        // Renew no later than halfway through the lease so RPC latency cannot expire it.
        long renewalMarginMillis = Math.max(config.renewalMarginMillis, config.leaseDurationMillis / 2L);
        LeaseCoordinator coordinator = new LeaseCoordinator(client, leases,
                Duration.ofMillis(config.renewalIntervalMillis), Duration.ofMillis(renewalMarginMillis));
        instance = new LoomRegionRuntime(leases, coordinator, new TickLeaseGate(coordinator, leases,
                Duration.ofMillis(config.acquisitionTimeoutMillis), LOGGER::warn), config.nodeId, ownership);
        LOGGER.warn("Loom Region tick guard is enabled for node {} using a local sidecar. "
                + "This does not yet replicate Minecraft chunks or entities between JVMs.", config.nodeId);
        if (ownership.restricted()) {
            LOGGER.warn("Loom Region ticking is restricted to {} Region center(s) in every dimension: {}",
                    ownership.size(), ownership);
        }
    }

    public static LoomRegionRuntime get() {
        return instance;
    }

    private LoomRegionRuntime(LeaseTable leases, LeaseCoordinator coordinator, TickLeaseGate gate,
                              String nodeId, RegionOwnership ownership) {
        this.leases = leases;
        this.coordinator = coordinator;
        this.gate = gate;
        this.ownership = ownership;
        this.nodeId = Objects.requireNonNull(nodeId, "node id");
    }

    /** True when this node may tick the given Region center under the configured allowlist. */
    public boolean owns(RegionPos center) {
        return this.ownership.allows(center.x, center.z);
    }

    synchronized void beginGameplayAdmission() {
        if (this.closed) {
            throw new IllegalStateException("Loom Region runtime is closed");
        }
        if (this.gameplayAdmissionStarted) {
            throw new IllegalStateException("Loom gameplay startup admission is already initialized");
        }
        this.gameplayAdmissionStarted = true;
    }

    Set<LoomGameplayAdmission.Center> configuredCenters() {
        return this.ownership.centers();
    }

    /** Full-footprint admission plus an immediate lease/fence validation for startup and player join. */
    CompletableFuture<Long> awaitGameplayWritable(RegionId center) {
        RegionPos centerPos = new RegionPos(center.x(), center.z());
        return this.awaitWritable(center.world(), centerPos).thenApply(ignored -> {
            Set<RegionPos> footprint = center.lockFootprint().stream()
                    .map(region -> new RegionPos(region.x(), region.z()))
                    .collect(Collectors.toUnmodifiableSet());
            Long epoch = this.validateWritable(center.world(), centerPos, footprint).get(centerPos);
            if (epoch == null) {
                throw new RegionNotAssignedException(center.world(), center.x(), center.z(),
                        "complete gameplay footprint did not publish its center lease epoch");
            }
            return epoch;
        });
    }

    /**
     * Waits for the complete lease footprint, then arms the local write fence for that footprint:
     * the Region scope gets a Region-scoped authorizer that checks the local lease table at the
     * storage commit boundary and its epoch is activated. Only after both are in place is the
     * caller allowed to tick. The shared authority remains authoritative: CommitChunk/CommitBatch
     * revalidate the same lease and epoch inside WithWritableLease before admitting the write.
     *
     * <p>Ownership and acquisition failures complete the future exceptionally with
     * {@link RegionNotAssignedException}. Empty Regions isolate that outcome; an occupied Region
     * must fail stop rather than freeze its players. The returned future never performs a blocking
     * RPC itself: the local lease check runs later at the storage commit boundary.</p>
     */
    public CompletableFuture<Void> awaitWritable(String world, RegionPos center) {
        RegionId centerId = new RegionId(world, center.x, center.z);
        if (!this.ownership.allows(center.x, center.z)) {
            return CompletableFuture.failedFuture(new RegionNotAssignedException(world, center.x, center.z,
                    "Region center is not listed in loom.owned-regions"));
        }
        if (this.closed) {
            return CompletableFuture.failedFuture(new RegionNotAssignedException(world, center.x, center.z,
                    "Loom Region runtime is closed"));
        }
        return this.gate.awaitWritable(centerId).handle((ignored, error) -> {
            if (error != null) {
                // Acquisition is atomic in LeaseCoordinator. A failed request publishes no partial
                // grants, so do not revoke unrelated, still-valid leases in overlapping footprints.
                throw new CompletionException(new RegionNotAssignedException(world, center.x, center.z,
                        "tick lease acquisition failed", error));
            }
            try {
                this.armWriteFence(centerId);
                return null;
            } catch (RuntimeException exception) {
                this.invalidateOwned(centerId.lockFootprint());
                if (exception instanceof RegionNotAssignedException ownershipFailure) {
                    throw new CompletionException(ownershipFailure);
                }
                throw new CompletionException(new RegionNotAssignedException(world, center.x, center.z,
                        "failed to arm the complete Region write-fence footprint", exception));
            }
        });
    }

    /**
     * Re-validates, inside the ShreddedPaper Region locks, that every locked Region still has a
     * live lease and that its local write fence is armed at exactly the leased epoch. A failure
     * invalidates the leases, closes their fences and raises {@link RegionNotAssignedException}:
     * the Region is skipped for this tick instead of mutating state it may no longer own.
     */
    public LoomWriteFence.TickEpochScope requireWritable(String world, RegionPos center, Set<RegionPos> lockedRegions) {
        return LoomWriteFence.bindTickEpochs(world, this.validateWritable(world, center, lockedRegions));
    }

    /** End-of-tick validation that does not replace the epoch scope pinned at admission. */
    public void revalidateWritable(String world, RegionPos center, Set<RegionPos> lockedRegions) {
        this.validateWritable(world, center, lockedRegions);
    }

    private Map<RegionPos, Long> validateWritable(String world, RegionPos center, Set<RegionPos> lockedRegions) {
        if (this.closed) {
            throw new RegionNotAssignedException(world, center.x, center.z, "Loom Region runtime is closed");
        }
        Map<RegionPos, Long> admittedEpochs = new HashMap<>();
        Set<RegionId> regions = lockedRegions.stream()
                .map(position -> new RegionId(world, position.x, position.z))
                .collect(Collectors.toUnmodifiableSet());
        RegionId centerId = new RegionId(world, center.x, center.z);
        if (regions.isEmpty() || !regions.contains(centerId)) {
            Set<RegionId> invalidation = new LinkedHashSet<>(regions);
            invalidation.add(centerId);
            this.invalidateOwned(invalidation);
            throw new RegionNotAssignedException(world, center.x, center.z,
                    "tick does not hold a complete Region lock footprint");
        }
        try {
            this.gate.requireWritable(regions);
        } catch (RuntimeException exception) {
            this.invalidateOwned(regions);
            throw new RegionNotAssignedException(world, center.x, center.z,
                    "Loom ownership or lease was lost before the Region tick", exception);
        }
        for (RegionId region : regions) {
            Long armedEpoch = this.armedLeaseEpochs.get(region);
            Lease lease = this.leases.get(region);
            long fenceEpoch = LoomWriteFence.currentEpoch(region.world(), region.x(), region.z());
            if (armedEpoch == null || lease == null || fenceEpoch <= 0
                    || lease.epoch() != armedEpoch || fenceEpoch != armedEpoch
                    || LoomWriteFence.isClosed(region.world(), region.x(), region.z())
                    || !LoomWriteFence.hasSharedAuthorizer(region.world(), region.x(), region.z(), this)) {
                this.invalidateOwned(regions);
                throw new RegionNotAssignedException(world, region.x(), region.z(),
                        "local write fence does not match the current lease epoch");
            }
            admittedEpochs.put(new RegionPos(region.x(), region.z()), armedEpoch);
        }
        return admittedEpochs;
    }

    /**
     * Arms the whole lock footprint, not only the center: a Region tick writes into its 3x3
     * footprint, so those writes must be authorized by the same lease epoch.
     * {@link LoomWriteFence#armSharedRegion} installs the local-lease authorizer and the epoch
     * under one Region write fence, so no commit can observe the epoch without the authorizer.
     */
    private synchronized void armWriteFence(RegionId center) {
        if (this.closed) {
            throw new RegionNotAssignedException(center.world(), center.x(), center.z(),
                    "Loom Region runtime is closed");
        }
        Set<RegionId> footprint = center.lockFootprint();
        try {
            this.gate.requireWritable(footprint);
        } catch (RuntimeException exception) {
            throw new RegionNotAssignedException(center.world(), center.x(), center.z(),
                    "lease footprint expired before the write fence was armed", exception);
        }
        Map<RegionId, Lease> leaseView = new HashMap<>();
        for (RegionId region : footprint) {
            Lease lease = this.leases.get(region);
            if (lease == null || lease.epoch() <= 0 || !this.nodeId.equals(lease.owner())
                    || lease.state() != Lease.State.LEADER) {
                throw new RegionNotAssignedException(center.world(), center.x(), center.z(),
                        "no live leader lease for footprint Region " + region);
            }
            leaseView.put(region, lease);
            long fenceEpoch = LoomWriteFence.currentEpoch(region.world(), region.x(), region.z());
            if (fenceEpoch > lease.epoch()) {
                // A migration or probe advanced this Region past the lease we know about. Do not
                // move it backwards, replace its authorizer, or close a fence owned by that flow.
                throw new RegionNotAssignedException(center.world(), center.x(), center.z(),
                        "local fence epoch " + fenceEpoch + " is ahead of lease epoch " + lease.epoch());
            }
        }
        for (RegionId region : footprint) {
            Lease lease = leaseView.get(region);
            boolean armRequired = LoomWriteFence.currentEpoch(region.world(), region.x(), region.z()) != lease.epoch()
                    || LoomWriteFence.isClosed(region.world(), region.x(), region.z())
                    || !LoomWriteFence.hasSharedAuthorizer(region.world(), region.x(), region.z(), this);
            if (armRequired) {
                RegionId authorizedRegion = region;
                long expectedGeneration = LoomWriteFence.fenceGeneration(region.world(), region.x(), region.z());
                try {
                    // The close generation and exact lease are rechecked under the Region write
                    // fence. A stale arm can never reopen a Region after ownership loss.
                    LoomWriteFence.armSharedRegion(region.world(), region.x(), region.z(), lease.epoch(),
                            expectedGeneration, this, () -> requireLeaseForArming(authorizedRegion, lease.epoch()),
                            (writeWorld, chunkX, chunkZ, epoch) ->
                                    requireLocalWriteLease(this.leases, this.nodeId, authorizedRegion, epoch));
                } catch (IllegalArgumentException | LoomEpochTable.FenceGenerationException exception) {
                    throw new RegionNotAssignedException(center.world(), region.x(), region.z(),
                            "local write fence changed while arming lease epoch " + lease.epoch(), exception);
                }
            }
            this.armedLeaseEpochs.put(region, lease.epoch());
        }
    }

    /**
     * Local pre-commit ownership check for the online chunk-save path. It replaces the old
     * per-chunk {@code AuthorizeWrite} RPC: the shared authority still validates the same lease
     * and epoch inside CommitChunk/CommitBatch's {@code WithWritableLease} before admitting the
     * write, so a stale or expired lease cannot commit. A local mismatch here is always an
     * authorization failure (retain the write and mark it UNCONFIRMED), never a stale discard and
     * never a silent local commit.
     *
     * <p>Expiry is checked locally as defense-in-depth so an already-expired lease cannot reach
     * any local confirmation (including the unchanged-payload shortcut). The authority's lease
     * expiry remains authoritative and is rechecked inside WithWritableLease at the storage
     * commit boundary.</p>
     */
    static void requireLocalWriteLease(LeaseTable leases, String nodeId, RegionId region, long expectedEpoch) {
        Lease lease = leases.get(region);
        if (lease == null || lease.epoch() != expectedEpoch || !nodeId.equals(lease.owner())
                || lease.state() != Lease.State.LEADER) {
            throw new LoomWriteFence.AuthorizationFailureException(
                    "local lease does not authorize write epoch " + expectedEpoch + " for Region " + region,
                    null, "LOCAL_LEASE");
        }
        if (!lease.expiresAt().isAfter(Instant.now())) {
            throw new LoomWriteFence.AuthorizationFailureException(
                    "local lease for Region " + region + " expired before write epoch " + expectedEpoch,
                    null, "LOCAL_LEASE");
        }
    }

    /** Runs inside the Region write fence immediately before the runtime authorizer is published. */
    private void requireLeaseForArming(RegionId region, long expectedEpoch) {
        if (this.closed) {
            throw new RegionNotAssignedException(region.world(), region.x(), region.z(),
                    "Loom Region runtime closed while arming the write fence");
        }
        Lease current = this.leases.get(region);
        if (current == null || current.epoch() != expectedEpoch || !this.nodeId.equals(current.owner())
                || current.state() != Lease.State.LEADER) {
            throw new RegionNotAssignedException(region.world(), region.x(), region.z(),
                    "lease changed while arming the Region write fence");
        }
        this.gate.requireWritable(Set.of(region));
    }


    /**
     * Closes only fences armed by this runtime. Fences are closed before their corresponding local
     * leases are revoked, and each revocation is epoch-aware so a delayed cleanup cannot remove a
     * newer acquisition. Foreign migration/probe fences are deliberately left untouched.
     */
    private synchronized void invalidateOwned(Set<RegionId> regions) {
        Map<RegionId, Long> owned = new LinkedHashMap<>();
        for (RegionId region : regions) {
            Long epoch = this.armedLeaseEpochs.get(region);
            if (epoch != null) {
                owned.put(region, epoch);
            }
        }
        for (Map.Entry<RegionId, Long> entry : owned.entrySet()) {
            RegionId region = entry.getKey();
            LoomWriteFence.closeSharedRegionIfCurrent(region.world(), region.x(), region.z(), entry.getValue(), this);
        }
        for (Map.Entry<RegionId, Long> entry : owned.entrySet()) {
            this.coordinator.invalidate(entry.getKey(), entry.getValue());
            this.armedLeaseEpochs.remove(entry.getKey(), entry.getValue());
        }
    }

    /** Test/operator failure cleanup; the authority still applies its normal expiry/drain rules. */
    public void stopTicking(String world, RegionPos center) {
        this.invalidateOwned(new RegionId(world, center.x, center.z).lockFootprint());
    }

    /** Stops new tick/probe admission while keeping leases and authorizers alive for the final save. */
    public synchronized void stopAdmissions() {
        this.closed = true;
    }

    @Override
    public synchronized void close() {
        this.closed = true;
        // Shutdown is not permission to bypass the shared authority. Close every Region armed by
        // this runtime before closing its client, so queued shutdown writes fail closed and retain
        // their data instead of becoming unauthenticated local commits.
        for (Map.Entry<RegionId, Long> armed : this.armedLeaseEpochs.entrySet()) {
            RegionId region = armed.getKey();
            LoomWriteFence.closeSharedRegionIfCurrent(region.world(), region.x(), region.z(), armed.getValue(), this);
        }
        this.armedLeaseEpochs.clear();
        try {
            this.coordinator.close();
        } finally {
            // Releases only an abandoned probe gate. Authorizers and local epochs deliberately
            // remain fail-closed; LoomWriteFence.clear() is not an authorization downgrade.
            LoomWriteFence.clear();
            instance = null;
        }
    }

    public LeaseTable leases() {
        return this.leases;
    }

    /**
     * Adopts a lease already granted during online WorldStore startup so the same
     * LeaseCoordinator renews it before the first tick or shutdown save.
     */
    public synchronized void adoptStartupLease(RegionId region, Lease lease) {
        if (this.closed) {
            throw new IllegalStateException("Loom Region runtime is closed");
        }
        if (region == null || lease == null || lease.epoch() <= 0L
                || !this.nodeId.equals(lease.owner()) || lease.state() != Lease.State.LEADER
                || !lease.expiresAt().isAfter(java.time.Instant.now())) {
            throw new IllegalArgumentException("startup lease is not a current leader lease for this node");
        }
        this.leases.update(region, lease);
    }

    /**
     * Typed per-Region ownership failure. The tick path isolates exactly this exception and
     * never routes it into {@code moonrise$setChunkSystemCrash}; any other tick body exception
     * still crashes the chunk system.
     */
    public static final class RegionNotAssignedException extends IllegalStateException {
        private final String world;
        private final int regionX;
        private final int regionZ;

        public RegionNotAssignedException(String world, int regionX, int regionZ, String message) {
            this(world, regionX, regionZ, message, null);
        }

        public RegionNotAssignedException(String world, int regionX, int regionZ, String message, Throwable cause) {
            super(message + " [world=" + world + ", region=" + regionX + "," + regionZ + "]", cause);
            this.world = world;
            this.regionX = regionX;
            this.regionZ = regionZ;
        }

        public String world() {
            return this.world;
        }

        public int regionX() {
            return this.regionX;
        }

        public int regionZ() {
            return this.regionZ;
        }
    }

    /** Best-effort classification for completion wrappers around the tick futures. */
    public static boolean isOwnershipFailure(Throwable throwable) {
        return ownershipFailure(throwable) != null;
    }

    /** Returns the typed ownership failure inside a completion wrapper, or {@code null}. */
    public static RegionNotAssignedException ownershipFailure(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < 8; depth++) {
            if (current instanceof RegionNotAssignedException ownershipFailure) {
                return ownershipFailure;
            }
            Throwable cause = current.getCause();
            if (cause == current) {
                return null;
            }
            current = cause;
        }
        return null;
    }

    /**
     * Immutable Region-center allowlist. Entries are the configured {@code x,z} Region centers,
     * deliberately not chunk coordinates, and are matched in every dimension.
     */
    static final class RegionOwnership {
        private static final Pattern ENTRY = Pattern.compile("\\s*(-?\\d+)\\s*,\\s*(-?\\d+)\\s*");

        private final Set<Long> centers;
        private final Set<String> configured;

        private RegionOwnership(Set<Long> centers, Set<String> configured) {
            this.centers = centers;
            this.configured = configured;
        }

        static RegionOwnership parse(Set<String> entries) {
            if (entries == null || entries.isEmpty()) {
                return new RegionOwnership(Set.of(), Set.of());
            }
            Set<Long> centers = new LinkedHashSet<>();
            Set<String> configured = new LinkedHashSet<>();
            for (String entry : entries) {
                if (entry == null) {
                    throw new IllegalArgumentException("loom.owned-regions entries must be strings formatted as 'x,z'");
                }
                Matcher matcher = ENTRY.matcher(entry);
                if (!matcher.matches()) {
                    throw new IllegalArgumentException(
                            "loom.owned-regions entry '" + entry + "' must be formatted as 'x,z' Region coordinates");
                }
                int x = coordinate(entry, matcher.group(1));
                int z = coordinate(entry, matcher.group(2));
                centers.add(pack(x, z));
                configured.add(x + "," + z);
            }
            return new RegionOwnership(Set.copyOf(centers), Set.copyOf(configured));
        }

        private static int coordinate(String entry, String value) {
            try {
                return Integer.parseInt(value);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException(
                        "loom.owned-regions entry '" + entry + "' has a Region coordinate outside the integer range",
                        exception);
            }
        }

        private static long pack(int x, int z) {
            return (long) x & 0xFFFFFFFFL | ((long) z & 0xFFFFFFFFL) << 32;
        }

        boolean allows(int x, int z) {
            return this.centers.isEmpty() || this.centers.contains(pack(x, z));
        }

        boolean restricted() {
            return !this.centers.isEmpty();
        }

        int size() {
            return this.centers.size();
        }

        Set<LoomGameplayAdmission.Center> centers() {
            return this.centers.stream()
                    .map(packed -> new LoomGameplayAdmission.Center((int) (long) packed, (int) (packed >> 32)))
                    .collect(Collectors.toUnmodifiableSet());
        }

        @Override
        public String toString() {
            return this.configured.toString();
        }
    }
}
