package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.loom.LoomCheckpointProbe;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.util.List;
import java.util.Locale;

/** Explicit isolated checkpoint experiment; not a live-world migration command. */
public final class LoomCheckpointProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();

    public LoomCheckpointProbeCommand() {
        super("loom-checkpoint-probe", "Exercise isolated Loom Region checkpoint capture and restore",
                "/loom-checkpoint-probe [capture|restore] [region-x] [region-z]", List.of());
        setPermission("shreddedpaper.command.loom-checkpoint-probe");
    }

    @Override
    public boolean execute(CommandSender sender, String label, String[] args) {
        if (!(sender instanceof ConsoleCommandSender console)) {
            sender.sendMessage("Only the server console may run this integration test");
            return true;
        }
        boolean restore = args.length > 0 && args[0].toLowerCase(Locale.ROOT).equals("restore");
        boolean capture = args.length == 0 || args[0].toLowerCase(Locale.ROOT).equals("capture");
        int coordinateStart = (restore || capture) && args.length > 0 ? 1 : 0;
        if ((!restore && !capture) || args.length - coordinateStart != 0 && args.length - coordinateStart != 2) {
            sender.sendMessage("Usage: /loom-checkpoint-probe [capture|restore] [region-x] [region-z]");
            return true;
        }
        try {
            RegionPos region = args.length - coordinateStart == 2
                    ? new RegionPos(Integer.parseInt(args[coordinateStart]), Integer.parseInt(args[coordinateStart + 1]))
                    : new RegionPos(0, 0);
            ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
            var future = restore ? LoomCheckpointProbe.restore(level, region) : LoomCheckpointProbe.capture(level, region);
            future.whenComplete((result, error) -> {
                if (error != null) {
                    LOGGER.error("LOOM_CHECKPOINT_PROBE failed world={} region={}", WorldUtil.getWorldName(level), region, error);
                } else {
                    LOGGER.info("LOOM_CHECKPOINT_PROBE {}", result);
                }
            });
            sender.sendMessage("Scheduled isolated checkpoint " + (restore ? "restore" : "capture") + " for " + region);
        } catch (NumberFormatException exception) {
            sender.sendMessage("Region coordinates must be integers");
        }
        return true;
    }
}
