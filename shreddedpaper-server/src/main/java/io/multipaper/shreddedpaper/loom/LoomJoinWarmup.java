package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.RegionId;
import net.minecraft.core.BlockPos;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.TicketType;
import net.minecraft.world.level.ChunkPos;
import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Optional join-path warmup: after gameplay admission (and READY), add the same PLAYER_SPAWN
 * ticket radius that the first joining player would add around the spawn chunk of each admitted
 * spawn Region. Chunk loading then happens while the node is waiting for entry traffic instead
 * of inside the first player join. Only admitted targets in the configured warmup worlds are
 * warmed, so non-owned Regions are never touched; the task is scheduled asynchronously and
 * never delays READY. A DONE line reports how many chunks were loaded when warmup completed or
 * its bounded wait elapsed.
 */
public final class LoomJoinWarmup {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int MAX_RADIUS = 4;
    static final long MAX_WAIT_NANOS = 15_000_000_000L;

    private LoomJoinWarmup() {
    }

    static void validate(ShreddedPaperConfiguration.Loom config) {
        if (config.joinWarmupEnabled && (config.joinWarmupRadius < 0 || config.joinWarmupRadius > MAX_RADIUS)) {
            throw new IllegalArgumentException("loom.join-warmup-radius must be 0.." + MAX_RADIUS);
        }
    }

    static ChunkPos chunkForPosition(BlockPos position) {
        return ChunkPos.containing(position);
    }

    static int chunkCount(int radius) {
        int side = radius * 2 + 1;
        return side * side;
    }

    static List<RegionId> warmupTargets(List<RegionId> targets, Set<String> worlds) {
        List<RegionId> selected = new ArrayList<>();
        if (targets == null || worlds == null) {
            return selected;
        }
        for (RegionId target : targets) {
            if (worlds.contains(target.world())) {
                selected.add(target);
            }
        }
        return selected;
    }

    static void schedule(MinecraftServer server, ShreddedPaperConfiguration.Loom config, List<RegionId> targets) {
        if (!config.joinWarmupEnabled || targets == null || targets.isEmpty()) {
            return;
        }
        validate(config);
        final List<RegionId> selected = warmupTargets(targets, config.joinWarmupWorlds);
        if (selected.isEmpty()) {
            LOGGER.info("LOOM_JOIN_WARMUP_SKIPPED targets={} worlds={} reason=no_configured_target",
                    targets.size(), config.joinWarmupWorlds);
            return;
        }
        final int radius = config.joinWarmupRadius;
        final List<RegionId> copy = List.copyOf(selected);
        LOGGER.info("LOOM_JOIN_WARMUP_SCHEDULED targets={} selected={} worlds={} radius={} chunks_per_target={}",
                targets.size(), copy.size(), config.joinWarmupWorlds, radius, chunkCount(radius));
        server.execute(() -> addTickets(server, copy, radius));
    }

    private static void addTickets(MinecraftServer server, List<RegionId> targets, int radius) {
        final long startedNanos = System.nanoTime();
        final List<WarmTarget> warmed = new ArrayList<>();
        for (RegionId target : targets) {
            ServerLevel level = findLevel(server, target.world());
            if (level == null) {
                LOGGER.warn("LOOM_JOIN_WARMUP_SKIPPED world={} region={},{} reason=level_not_found",
                        target.world(), target.x(), target.z());
                continue;
            }
            org.bukkit.Location spawn = level.getWorld().getSpawnLocation();
            ChunkPos center = new ChunkPos(spawn.getBlockX() >> 4, spawn.getBlockZ() >> 4);
            try {
                level.getChunkSource().addTicketWithRadius(TicketType.PLAYER_SPAWN, center, radius);
                warmed.add(new WarmTarget(level, center));
                LOGGER.info("LOOM_JOIN_WARMUP_TICKET world={} region={},{} spawn_chunk={},{} radius={}",
                        target.world(), target.x(), target.z(), center.x, center.z, radius);
            } catch (RuntimeException failure) {
                LOGGER.warn("LOOM_JOIN_WARMUP_FAILED world={} region={},{} spawn_chunk={},{} error={}",
                        target.world(), target.x(), target.z(), center.x, center.z, failure.toString());
            }
        }
        LOGGER.info("LOOM_JOIN_WARMUP_TICKETS targets={} scheduled={} radius={} chunks_per_target={}",
                targets.size(), warmed.size(), radius, chunkCount(radius));
        if (warmed.isEmpty()) {
            LOGGER.info("LOOM_JOIN_WARMUP_DONE targets={} chunks=0 loaded=0 waited_ms={} completed=false reason=no_tickets",
                    targets.size(), java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos));
            return;
        }
        poll(server, warmed, radius, startedNanos, startedNanos + MAX_WAIT_NANOS);
    }

    private static void poll(MinecraftServer server, List<WarmTarget> targets, int radius,
                             long startedNanos, long deadlineNanos) {
        int total = 0;
        int loaded = 0;
        for (WarmTarget target : targets) {
            ServerLevel level = target.level();
            ChunkPos center = target.center();
            for (int dx = -radius; dx <= radius; dx++) {
                for (int dz = -radius; dz <= radius; dz++) {
                    total++;
                    if (level.getChunkSource().getChunkNow(center.x + dx, center.z + dz) != null) {
                        loaded++;
                    }
                }
            }
        }
        if (loaded >= total || System.nanoTime() >= deadlineNanos) {
            LOGGER.info("LOOM_JOIN_WARMUP_DONE targets={} chunks={} loaded={} waited_ms={} completed={} reason={}",
                    targets.size(), total, loaded,
                    java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos),
                    loaded >= total, loaded >= total ? "complete" : "timeout");
            return;
        }
        try {
            server.execute(() -> poll(server, targets, radius, startedNanos, deadlineNanos));
        } catch (RuntimeException failure) {
            LOGGER.warn("LOOM_JOIN_WARMUP_POLL_FAILED targets={} loaded={} total={} error={}",
                    targets.size(), loaded, total, failure.toString());
        }
    }

    private static ServerLevel findLevel(MinecraftServer server, String world) {
        for (ServerLevel level : server.getAllLevels()) {
            if (WorldUtil.getWorldName(level).equals(world)) {
                return level;
            }
        }
        return null;
    }

    private record WarmTarget(ServerLevel level, ChunkPos center) {
    }
}
