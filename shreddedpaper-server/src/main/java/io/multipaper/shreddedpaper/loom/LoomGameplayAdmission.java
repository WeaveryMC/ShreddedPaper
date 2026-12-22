package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import net.minecraft.core.BlockPos;
import net.minecraft.network.Connection;
import net.minecraft.network.chat.Component;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Startup, join and occupied-Region failure coordination for real Loom gameplay. */
public final class LoomGameplayAdmission {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final Comparator<RegionId> REGION_ORDER = Comparator.comparing(RegionId::world)
            .thenComparingInt(RegionId::x).thenComparingInt(RegionId::z);
    private static final AtomicBoolean FAIL_STOP_REQUESTED = new AtomicBoolean();

    private LoomGameplayAdmission() {
    }

    /** Called after initial levels load and before POSTWORLD, the first save, or player connections. */
    public static void startAfterLevels(MinecraftServer server, ShreddedPaperConfiguration.Loom config) {
        if (LoomWorldStoreOnline.startupFailed()) {
            LOGGER.error("LOOM_GAMEPLAY_STARTUP_SKIPPED reason=worldstore_startup_failed");
            return;
        }
        if (!config.enabled) {
            LoomPlayerSession.start(config);
            LoomPlayerDataReplication.start(config);
            LoomStandbyGate.markReady();
            return;
        }
        RegionId[] current = new RegionId[1];
        final long admissionStarted = System.nanoTime();
        try {
            LoomPlayerSession.start(config);
            LoomPlayerDataReplication.start(config);
            LoomRegionRuntime runtime = LoomRegionRuntime.get();
            if (runtime == null) {
                throw new IllegalStateException("Loom is enabled but its Region runtime is unavailable");
            }
            LoomJoinWarmup.validate(config);
            runtime.beginGameplayAdmission();
            FAIL_STOP_REQUESTED.set(false);

            List<WorldSpawn> worlds = new ArrayList<>();
            for (ServerLevel level : server.getAllLevels()) {
                RegionPos spawn = RegionPos.forLocation(level.getWorld().getSpawnLocation());
                worlds.add(new WorldSpawn(WorldUtil.getWorldName(level), spawn.x, spawn.z));
            }
            List<RegionId> targets = startupTargets(worlds, runtime.configuredCenters());
            admitAll(targets, config.nodeId, target -> {
                current[0] = target;
                return runtime.awaitGameplayWritable(target);
            }, ready -> LOGGER.info("{}", ready.logRecord()));
            LOGGER.info("LOOM_GAMEPLAY_ADMISSION_DONE targets={} duration_ms={}", targets.size(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - admissionStarted));
            LoomStandbyGate.markReady();
            LoomJoinWarmup.schedule(server, config, targets);
        } catch (RuntimeException failure) {
            server.abnormalExit = true;
            if (current[0] == null) {
                LOGGER.error("LOOM_GAMEPLAY_STARTUP_FAILED error={}", failure.toString(), failure);
            } else {
                LOGGER.error("LOOM_GAMEPLAY_STARTUP_FAILED world={} region={},{} error={}",
                        current[0].world(), current[0].x(), current[0].z(), failure.toString(), failure);
            }
            throw failure;
        }
    }

    /**
     * Computes at most one startup target per initial dimension: its actual spawn center when this
     * node owns it. Other configured centers remain on-demand so startup cannot take another node's
     * spawn lease. With no allowlist, every initial dimension's spawn center is admitted.
     */
    static List<RegionId> startupTargets(Collection<WorldSpawn> worlds, Set<Center> configuredCenters) {
        Objects.requireNonNull(worlds, "worlds");
        Objects.requireNonNull(configuredCenters, "configured centers");
        if (worlds.isEmpty()) {
            throw new IllegalStateException("Loom gameplay admission found no initial ServerLevel targets");
        }
        TreeMap<String, WorldSpawn> uniqueWorlds = new TreeMap<>();
        for (WorldSpawn world : worlds) {
            Objects.requireNonNull(world, "world");
            // Constructing the id applies the same world-name validation as every lease request.
            new RegionId(world.world(), world.spawnRegionX(), world.spawnRegionZ());
            if (uniqueWorlds.putIfAbsent(world.world(), world) != null) {
                throw new IllegalStateException("duplicate Loom gameplay initial dimension " + world.world());
            }
        }

        TreeSet<RegionId> targets = new TreeSet<>(REGION_ORDER);
        for (WorldSpawn world : uniqueWorlds.values()) {
            Center spawnCenter = new Center(world.spawnRegionX(), world.spawnRegionZ());
            if (configuredCenters.isEmpty() || configuredCenters.contains(spawnCenter)) {
                targets.add(new RegionId(world.world(), spawnCenter.x(), spawnCenter.z()));
            }
        }
        return validateFootprints(targets);
    }

    private static List<RegionId> validateFootprints(Collection<RegionId> targets) {
        Set<RegionId> unique = new HashSet<>();
        for (RegionId target : targets) {
            Objects.requireNonNull(target, "target");
            if (!unique.add(target)) {
                throw new IllegalStateException("duplicate Loom gameplay admission target " + target);
            }
            try {
                target.lockFootprint();
            } catch (ArithmeticException exception) {
                throw new IllegalArgumentException("Loom gameplay Region footprint exceeds integer bounds: " + target,
                        exception);
            }
        }
        return List.copyOf(targets);
    }

    /** Publishes no READY record until every target has a validated center epoch. */
    static List<Ready> admitAll(List<RegionId> targets, String owner, GameplayWriter writer,
                                Consumer<Ready> publisher) {
        List<RegionId> validated = validateFootprints(targets);
        Objects.requireNonNull(writer, "writer");
        Objects.requireNonNull(publisher, "publisher");
        List<Ready> ready = new ArrayList<>(validated.size());
        for (RegionId target : validated) {
            ready.add(new Ready(target, owner, writer.awaitWritable(target).join()));
        }
        List<Ready> published = List.copyOf(ready);
        published.forEach(publisher);
        return published;
    }

    /** Admits a spawn only through the runtime's bounded, complete-footprint lease and fence path. */
    public static void admitSpawn(ServerLevel level, BlockPos spawnPosition, Connection connection,
                                  Runnable scheduleSpawn) {
        RegionPos center = RegionPos.forBlockPos(spawnPosition);
        RegionId target;
        try {
            target = new RegionId(WorldUtil.getWorldName(level), center.x, center.z);
        } catch (RuntimeException failure) {
            rejectJoin(connection, WorldUtil.getWorldName(level), center, failure);
            return;
        }
        LoomRegionRuntime runtime = LoomRegionRuntime.get();
        JoinDecision decision = joinDecision(runtime != null, runtime != null && runtime.owns(center));
        if (decision != JoinDecision.ADMIT) {
            rejectJoin(connection, target.world(), center,
                    new LoomRegionRuntime.RegionNotAssignedException(target.world(), target.x(), target.z(),
                            decision.reason()));
            return;
        }
        try {
            runtime.awaitGameplayWritable(target).whenComplete((ignored, failure) -> {
                if (failure != null) {
                    rejectJoin(connection, target.world(), center, failure);
                    return;
                }
                try {
                    if (connection.isConnected()) {
                        scheduleSpawn.run();
                    }
                } catch (RuntimeException schedulingFailure) {
                    rejectJoin(connection, target.world(), center, schedulingFailure);
                }
            });
        } catch (RuntimeException failure) {
            rejectJoin(connection, target.world(), center, failure);
        }
    }

    static JoinDecision joinDecision(boolean runtimePresent, boolean owned) {
        if (!runtimePresent) {
            return JoinDecision.RUNTIME_MISSING;
        }
        return owned ? JoinDecision.ADMIT : JoinDecision.NOT_OWNED;
    }

    private static void rejectJoin(Connection connection, String world, RegionPos center, Throwable failure) {
        Throwable cause = LoomRegionRuntime.ownershipFailure(failure);
        if (cause == null) {
            cause = failure;
        }
        String reason = "Loom gameplay admission rejected for world " + world + " Region "
                + center.x + "," + center.z + ": " + cause;
        LOGGER.warn("LOOM_GAMEPLAY_JOIN_REJECTED world={} region={},{} error={}",
                world, center.x, center.z, cause.toString(), failure);
        connection.disconnect(Component.literal(reason));
    }

    /**
     * Empty unowned Regions remain isolated. An occupied Region cannot be allowed to freeze, so its
     * first failure requests an ordered main-thread shutdown while abnormalExit preserves failure status.
     */
    public static boolean handleRegionFailure(ServerLevel level, RegionPos center, int playerCount,
                                              Throwable failure) {
        if (failureAction(playerCount) == FailureAction.ISOLATE_EMPTY_REGION) {
            return false;
        }
        MinecraftServer server = level.getServer();
        server.abnormalExit = true;
        String world = WorldUtil.getWorldName(level);
        if (FAIL_STOP_REQUESTED.compareAndSet(false, true)) {
            LOGGER.error("LOOM_GAMEPLAY_FAIL_STOP world={} region={},{} players={} error={}",
                    world, center.x, center.z, playerCount, failure.toString(), failure);
            try {
                server.executeIfPossible(() -> server.halt(false));
            } catch (RuntimeException schedulingFailure) {
                if (!server.isStopped()) {
                    // executeIfPossible rejects only after shutdown has begun. If a different server
                    // implementation rejects while still running, never leave occupied Regions frozen.
                    LOGGER.error("LOOM_GAMEPLAY_FAIL_STOP_SCHEDULING_FAILED world={} region={},{} error={}",
                            world, center.x, center.z, schedulingFailure.toString(), schedulingFailure);
                    server.halt(false);
                }
            }
        }
        return true;
    }

    static FailureAction failureAction(int playerCount) {
        if (playerCount < 0) {
            throw new IllegalArgumentException("player count cannot be negative");
        }
        return playerCount == 0 ? FailureAction.ISOLATE_EMPTY_REGION : FailureAction.FAIL_STOP_PLAYERS;
    }

    record WorldSpawn(String world, int spawnRegionX, int spawnRegionZ) {
    }

    record Center(int x, int z) {
    }

    record Ready(RegionId target, String owner, long epoch) {
        Ready {
            Objects.requireNonNull(target, "target");
            if (owner == null || owner.isBlank() || epoch <= 0L) {
                throw new IllegalArgumentException("a positive lease epoch and node owner are required");
            }
        }

        String logRecord() {
            return "LOOM_GAMEPLAY_READY world=" + this.target.world() + " region=" + this.target.x() + ","
                    + this.target.z() + " owner=" + this.owner + " epoch=" + this.epoch;
        }
    }

    enum JoinDecision {
        ADMIT("admitted"),
        RUNTIME_MISSING("Loom is enabled but its Region runtime is unavailable"),
        NOT_OWNED("Region center is not listed in loom.owned-regions; cross-node player migration is unsupported");

        private final String reason;

        JoinDecision(String reason) {
            this.reason = reason;
        }

        String reason() {
            return this.reason;
        }
    }

    enum FailureAction {
        ISOLATE_EMPTY_REGION,
        FAIL_STOP_PLAYERS
    }

    @FunctionalInterface
    interface GameplayWriter {
        CompletableFuture<Long> awaitWritable(RegionId target);
    }
}
