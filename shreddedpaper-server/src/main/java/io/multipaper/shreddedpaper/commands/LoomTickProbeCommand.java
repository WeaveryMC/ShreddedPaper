package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.LevelChunkRegion;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Explicit operator-only smoke test for the actual Region tick path. */
public final class LoomTickProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final AtomicLong COMPLETED_TICKS = new AtomicLong();

    public LoomTickProbeCommand() {
        super("loom-tick-probe", "Exercise the Loom Region tick guard", "/loom-tick-probe", List.of());
        setPermission("shreddedpaper.command.loom-tick-probe");
    }

    @Override
    public boolean execute(CommandSender sender, String label, String[] args) {
        if (!ShreddedPaperConfiguration.get().loom.enabled || !ShreddedPaperConfiguration.get().loom.tickProbeEnabled) {
            sender.sendMessage("Loom tick probe is disabled; set loom.tick-probe-enabled=true for isolated tests only");
            return true;
        }
        if (!(sender instanceof ConsoleCommandSender console)) {
            sender.sendMessage("Only the server console may run this integration test");
            return true;
        }
        ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
        LevelChunkRegion region = level.getChunkSource().tickingRegions.getOrCreate(new RegionPos(0, 0));
        io.multipaper.shreddedpaper.threading.ShreddedPaperChunkTicker ticker = level.getChunkSource().getShreddedPaperChunkTicker();
        java.util.concurrent.CompletableFuture<Void> tick = level.chunkScheduler.schedule(region.getRegionPos(), () -> {
            try {
                ticker.tickRegionForTest(level, region);
                long count = COMPLETED_TICKS.incrementAndGet();
                LOGGER.info("LOOM_TICK_PROBE completed world={} region={} count={}", WorldUtil.getWorldName(level), region.getRegionPos(), count);
            } catch (RuntimeException exception) {
                LOGGER.error("LOOM_TICK_PROBE rejected world={} region={} reason={}", WorldUtil.getWorldName(level), region.getRegionPos(), exception.toString());
                throw exception;
            }
        });
        tick.whenComplete((ignored, error) -> {
            if (error != null) {
                LOGGER.error("LOOM_TICK_PROBE failed: {}", error.toString());
            }
        });
        sender.sendMessage("Scheduled a real Region tick probe for " + WorldUtil.getWorldName(level));
        return true;
    }
}
