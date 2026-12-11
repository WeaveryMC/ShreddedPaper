package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.loom.LoomWorldStoreProbe;
import io.multipaper.shreddedpaper.loom.LoomWorldStoreRegion;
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
import java.util.concurrent.CompletableFuture;

/** Explicit single-chunk and full-Region crash experiments, never live-world restore commands. */
public final class LoomWorldStoreProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final String USAGE = "/loom-worldstore-probe save <region-x> <region-z> <uuid> <previous-sequence> <stone|gold>"
            + " | /loom-worldstore-probe restore <region-x> <region-z> <stone|gold>"
            + " | /loom-worldstore-probe save-region <region-x> <region-z> <uuid> <previous-sequence> checkpoint"
            + " | /loom-worldstore-probe restore-region <region-x> <region-z>"
            + " | /loom-worldstore-probe region-status <region-x> <region-z>"
            + " | /loom-worldstore-probe stale-region <region-x> <region-z> <epoch>"
            + " | /loom-worldstore-probe pause-region-auto-save | resume-region-auto-save | stop-region-auto-save";

    public LoomWorldStoreProbeCommand() {
        super("loom-worldstore-probe", "Exercise isolated Loom WorldStore chunk and Region recovery", USAGE, List.of());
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
        String mode = args.length == 0 ? "" : args[0];
        boolean chunkSave = args.length == 6 && mode.equals("save");
        boolean chunkRestore = args.length == 4 && mode.equals("restore");
        boolean regionSave = args.length == 6 && mode.equals("save-region");
        boolean regionRestore = args.length == 3 && mode.equals("restore-region");
        boolean regionStatus = args.length == 3 && mode.equals("region-status");
        boolean staleRegion = args.length == 4 && mode.equals("stale-region");
        boolean pauseAutoSave = args.length == 1 && mode.equals("pause-region-auto-save");
        boolean resumeAutoSave = args.length == 1 && mode.equals("resume-region-auto-save");
        boolean stopAutoSave = args.length == 1 && mode.equals("stop-region-auto-save");
        if (!chunkSave && !chunkRestore && !regionSave && !regionRestore && !regionStatus && !staleRegion
                && !pauseAutoSave && !resumeAutoSave && !stopAutoSave) {
            sender.sendMessage("Usage: " + USAGE);
            return true;
        }
        if (pauseAutoSave || resumeAutoSave || stopAutoSave) {
            io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave autoSave =
                    io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave.get();
            if (autoSave != null) {
                if (pauseAutoSave) {
                    autoSave.pause();
                } else if (resumeAutoSave) {
                    autoSave.resume();
                } else {
                    autoSave.stopAdmissions();
                }
            }
            LOGGER.info("LOOM_WORLDSTORE_AUTO_SAVE_{}", pauseAutoSave ? "PAUSED" : resumeAutoSave ? "RESUMED" : "STOPPED");
            return true;
        }
        String fixture = chunkSave || chunkRestore || regionSave ? args[args.length - 1] : "";
        if ((chunkSave || chunkRestore) && !fixture.equals("stone") && !fixture.equals("gold")
                || regionSave && !fixture.equals("checkpoint")) {
            sender.sendMessage("WorldStore chunk fixture must be stone or gold; a Region snapshot uses checkpoint");
            return true;
        }
        try {
            RegionPos region = new RegionPos(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
            Math.multiplyExact(region.x, RegionPos.REGION_SIZE);
            Math.multiplyExact(region.z, RegionPos.REGION_SIZE);
            UUID operation = chunkSave || regionSave ? UUID.fromString(args[3]) : null;
            long previousSequence = chunkSave || regionSave ? Long.parseLong(args[4]) : 0;
            if ((chunkSave || regionSave) && (!operation.toString().equalsIgnoreCase(args[3])
                    || operation.equals(new UUID(0, 0)) || previousSequence < 0)) {
                throw new IllegalArgumentException("invalid operation ID or previous sequence");
            }
            long staleEpoch = staleRegion ? Long.parseLong(args[3]) : 0;
            if (staleRegion && staleEpoch <= 0) {
                throw new IllegalArgumentException("stale epoch must be positive");
            }
            ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
            CompletableFuture<String> result = switch (mode) {
                case "save" -> LoomWorldStoreProbe.save(level, region, operation, previousSequence, fixture);
                case "restore" -> LoomWorldStoreRestore.restore(level, region, fixture);
                case "save-region" -> LoomWorldStoreRegion.saveRegion(level, region, operation, previousSequence);
                case "restore-region" -> LoomWorldStoreRegion.restoreRegion(level, region);
                case "region-status" -> LoomWorldStoreRegion.regionStatus(level, region);
                case "stale-region" -> LoomWorldStoreRegion.probeStaleRegion(level, region, staleEpoch);
                default -> throw new IllegalArgumentException("unknown WorldStore probe mode");
            };
            result.whenComplete((message, failure) -> {
                if (failure != null) {
                    LOGGER.error("LOOM_WORLDSTORE_FAILED mode={} world={} region={} error={}", mode,
                            WorldUtil.getWorldName(level), region, failure, failure);
                } else {
                    LOGGER.info("{}", message);
                }
            });
            sender.sendMessage("Scheduled isolated WorldStore " + mode + " for " + region);
        } catch (IllegalArgumentException | ArithmeticException exception) {
            sender.sendMessage("LOOM_WORLDSTORE_FAILED: invalid coordinates, operation ID, epoch or previous sequence");
        }
        return true;
    }
}
