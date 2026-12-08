package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.LeaseCoordinator;
import mc.weavery.loom.region.LeaseTable;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.TickLeaseGate;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/** Version-specific Minecraft wiring for the version-independent Loom client. */
public final class LoomRegionRuntime implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static volatile LoomRegionRuntime instance;

    private final LeaseTable leases;
    private final LeaseCoordinator coordinator;
    private final TickLeaseGate gate;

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
        RegionControlClient client = new RegionControlClient(config.sidecarAddress, config.nodeId,
                Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis));
        LeaseTable leases = new LeaseTable(config.nodeId, Duration.ofMillis(config.tickSafetyMarginMillis));
        LeaseCoordinator coordinator = new LeaseCoordinator(client, leases, Duration.ofMillis(config.renewalIntervalMillis));
        instance = new LoomRegionRuntime(leases, coordinator, new TickLeaseGate(coordinator, leases,
                Duration.ofMillis(config.acquisitionTimeoutMillis), LOGGER::warn));
        LOGGER.warn("Loom Region tick guard is enabled for node {} using a local sidecar. "
                + "This does not yet replicate Minecraft chunks or entities between JVMs.", config.nodeId);
    }

    public static LoomRegionRuntime get() {
        return instance;
    }

    private LoomRegionRuntime(LeaseTable leases, LeaseCoordinator coordinator, TickLeaseGate gate) {
        this.leases = leases;
        this.coordinator = coordinator;
        this.gate = gate;
    }

    public CompletableFuture<Void> awaitWritable(String world, RegionPos center) {
        return this.gate.awaitWritable(new RegionId(world, center.x, center.z));
    }

    public void requireWritable(String world, Set<RegionPos> lockedRegions) {
        Set<RegionId> regions = lockedRegions.stream()
                .map(position -> new RegionId(world, position.x, position.z))
                .collect(Collectors.toUnmodifiableSet());
        this.gate.requireWritable(regions);
    }

    @Override
    public void close() {
        this.coordinator.close();
        LoomWriteFence.clear();
        instance = null;
    }

    public LeaseTable leases() {
        return this.leases;
    }
}
