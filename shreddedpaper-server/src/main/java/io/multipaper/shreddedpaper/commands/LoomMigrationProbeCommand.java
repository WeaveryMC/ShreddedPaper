package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.loom.LoomMigrationProbe;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.util.List;

/** Explicit console-only two-JVM checkpoint handoff experiment. */
public final class LoomMigrationProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();

    public LoomMigrationProbeCommand() {
        super("loom-migration-probe", "Exercise an ordered two-JVM checkpoint handoff",
                "/loom-migration-probe <prepare|accept|authorize|complete|commit|commit-stale> ...", List.of());
        setPermission("shreddedpaper.command.loom-migration-probe");
    }

    @Override
    public boolean execute(CommandSender sender, String label, String[] args) {
        if (!(sender instanceof ConsoleCommandSender console)) {
            sender.sendMessage("Only the server console may run this integration test");
            return true;
        }
        ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
        try {
            if (args.length == 5 && args[0].equals("prepare")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                LoomMigrationProbe.prepare(level, region, args[3], args[4]).whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
            if (args.length == 8 && args[0].equals("accept")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                LoomMigrationProbe.accept(level, region, args[3], args[4], args[5],
                        Long.parseLong(args[6]), Long.parseLong(args[7])).whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
            if (args.length == 4 && args[0].equals("authorize")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                LoomMigrationProbe.authorize(level, region, Long.parseLong(args[3]))
                        .whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
            if (args.length == 3 && args[0].equals("complete")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                LoomMigrationProbe.complete(level, region).whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
            if ((args.length == 3 || args.length == 4) && args[0].equals("commit")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                long queuedEpoch = args.length == 4 ? Long.parseLong(args[3]) : 0;
                LoomMigrationProbe.probeCommitFailure(level, region, queuedEpoch)
                        .whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
            if (args.length == 3 && args[0].equals("commit-stale")) {
                RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
                LoomMigrationProbe.probeStaleCommit(level, region)
                        .whenComplete((result, error) -> log(level, region, result, error));
                return true;
            }
        } catch (NumberFormatException exception) {
            sender.sendMessage("Region coordinates, epoch, and drain time must be numeric");
            return true;
        }
        sender.sendMessage("Usage: prepare <x> <z> <target> <source-address> | accept <x> <z> <source> <source-address> <checkpoint-id> <epoch> <drain-ms> | authorize <x> <z> <epoch> | complete <x> <z> | commit <x> <z> [queued-epoch] | commit-stale <x> <z>");
        return true;
    }

    private static void log(ServerLevel level, RegionPos region, String result, Throwable error) {
        if (error != null) {
            LOGGER.error("LOOM_MIGRATION_PROBE failed world={} region={}", WorldUtil.getWorldName(level), region, error);
        } else {
            LOGGER.info(result);
        }
    }
}
