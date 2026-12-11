package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.loom.LoomWorldStoreProbe;
import io.multipaper.shreddedpaper.loom.LoomWorldStoreRestore;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.util.List;
import java.util.UUID;

/** Explicit single-chunk crash experiment, never a live-world restore command. */
public final class LoomWorldStoreProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final String USAGE = "/loom-worldstore-probe save <region-x> <region-z> <uuid> <previous-sequence> <stone|gold>"
            + " | /loom-worldstore-probe restore <region-x> <region-z> <stone|gold>";

    public LoomWorldStoreProbeCommand() {
        super("loom-worldstore-probe", "Exercise isolated Loom WorldStore chunk save and restore", USAGE, List.of());
        setPermission("shreddedpaper.command.loom-worldstore-probe");
    }

    @Override
    public boolean execute(CommandSender sender, String label, String[] args) {
        if (!(sender instanceof ConsoleCommandSender console)) {
            sender.sendMessage("Only the server console may run this integration test");
            return true;
        }
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        if (!config.worldStoreProbeEnabled || config.enabled || config.tickProbeEnabled || config.checkpointProbeEnabled
                || config.migrationProbeEnabled || !console.getServer().getOnlinePlayers().isEmpty() || RegionPos.REGION_SIZE != 8) {
            sender.sendMessage("LOOM_WORLDSTORE_FAILED: use an empty disposable server with 8x8 Regions and only the WorldStore probe enabled");
            return true;
        }
        boolean save = args.length == 6 && args[0].equals("save");
        boolean restore = args.length == 4 && args[0].equals("restore");
        if (!save && !restore) {
            sender.sendMessage("Usage: " + USAGE);
            return true;
        }
        String fixture = args[args.length - 1];
        if (!fixture.equals("stone") && !fixture.equals("gold")) {
            sender.sendMessage("WorldStore probe fixture must be stone or gold");
            return true;
        }
        try {
            RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
            Math.multiplyExact(region.x, RegionPos.REGION_SIZE);
            Math.multiplyExact(region.z, RegionPos.REGION_SIZE);
            UUID operation = save ? UUID.fromString(args[3]) : null;
            long previousSequence = save ? Long.parseLong(args[4]) : 0;
            if (save && (!operation.toString().equalsIgnoreCase(args[3]) || operation.equals(new UUID(0, 0))
                    || previousSequence < 0)) {
                throw new IllegalArgumentException("invalid operation ID or previous sequence");
            }
            ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
            var result = save ? LoomWorldStoreProbe.save(level, region, operation, previousSequence, fixture)
                    : LoomWorldStoreRestore.restore(level, region, fixture);
            result.whenComplete((message, failure) -> {
                if (failure != null) {
                    LOGGER.error("LOOM_WORLDSTORE_FAILED mode={} world={} region={}", args[0],
                            WorldUtil.getWorldName(level), region, failure);
                } else {
                    LOGGER.info("{}", message);
                }
            });
            sender.sendMessage("Scheduled isolated WorldStore " + args[0] + " for " + region);
        } catch (IllegalArgumentException | ArithmeticException exception) {
            sender.sendMessage("LOOM_WORLDSTORE_FAILED: invalid coordinates, operation ID or previous sequence");
        }
        return true;
    }
}
