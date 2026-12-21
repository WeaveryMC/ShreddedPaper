package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.RegionId;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.TicketType;
import net.minecraft.core.BlockPos;
import net.minecraft.world.level.ChunkPos;
import org.slf4j.Logger;

import java.util.List;

/**
 * Optional join-path warmup: after gameplay admission (and READY), add the same PLAYER_SPAWN
 * ticket radius that the first joining player would add around each admitted spawn Region
 * center. Chunk loading then happens while the node is waiting for entry traffic instead of
 * inside the first player join. Only admitted targets are warmed, so non-owned Regions are
 * never touched; the task is scheduled asynchronously and never delays READY.
 */
public final class LoomJoinWarmup {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int MAX_RADIUS = 6;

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

    static void schedule(MinecraftServer server, ShreddedPaperConfiguration.Loom config, List<RegionId> targets) {
        if (!config.joinWarmupEnabled || targets == null || targets.isEmpty()) {
            return;
        }
        validate(config);
        final int radius = config.joinWarmupRadius;
        final List<RegionId> copy = List.copyOf(targets);
        LOGGER.info("LOOM_JOIN_WARMUP_SCHEDULED targets={} radius={} chunks_per_target={}",
                copy.size(), radius, chunkCount(radius));
        server.execute(() -> {
            int scheduled = 0;
            for (RegionId target : copy) {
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
                    scheduled++;
                    LOGGER.info("LOOM_JOIN_WARMUP_TICKET world={} region={},{} spawn_chunk={},{} radius={}",
                            target.world(), target.x(), target.z(), center.x, center.z, radius);
                } catch (RuntimeException failure) {
                    LOGGER.warn("LOOM_JOIN_WARMUP_FAILED world={} region={},{} spawn_chunk={},{} error={}",
                            target.world(), target.x(), target.z(), center.x, center.z, failure.toString());
                }
            }
            LOGGER.info("LOOM_JOIN_WARMUP_TICKETS targets={} scheduled={} radius={} chunks_per_target={}",
                    copy.size(), scheduled, radius, chunkCount(radius));
        });
    }

    private static ServerLevel findLevel(MinecraftServer server, String world) {
        for (ServerLevel level : server.getAllLevels()) {
            if (WorldUtil.getWorldName(level).equals(world)) {
                return level;
            }
        }
        return null;
    }
}
