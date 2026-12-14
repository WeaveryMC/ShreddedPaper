package io.multipaper.shreddedpaper.commands;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.loom.LoomPlayerSession;
import net.minecraft.server.MinecraftServer;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** Explicit loopback-only real-player session handoff experiment. */
public final class LoomPlayerMigrationCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final String PERMISSION = "shreddedpaper.command.loom-player-migration";
    private static final String USAGE = "/loom-player-migration start <name> <targetNode>"
            + " | /loom-player-migration prepare-target <uuid> <x> <y> <z> <yaw> <pitch>"
            + " | /loom-player-migration commit <uuid> <host> <port>";

    public LoomPlayerMigrationCommand() {
        super("loom-player-migration", "Exercise an isolated loopback Loom player session handoff", USAGE, List.of());
        setPermission(PERMISSION);
    }

    /** Console is always allowed; every other sender must be both op and explicitly permitted. */
    public static boolean isAuthorized(CommandSender sender) {
        return sender instanceof ConsoleCommandSender || sender.isOp() && sender.hasPermission(PERMISSION);
    }

    /** Parsed command input, kept separate from server and RPC state for focused validation tests. */
    public sealed interface Arguments {
        record Start(String name, String targetNode) implements Arguments {
        }

        record PrepareTarget(UUID playerId, double x, double y, double z, float yaw, float pitch) implements Arguments {
        }

        record Commit(UUID playerId, String host, int port) implements Arguments {
        }
    }

    /** @throws IllegalArgumentException if the operation, arity, UUID, number, host, or port is invalid */
    public static Arguments parseArguments(String[] args) {
        String operation = args.length == 0 ? "" : args[0];
        return switch (operation) {
            case "start" -> {
                requireArity(args, 3);
                yield new Arguments.Start(args[1], args[2]);
            }
            case "prepare-target" -> {
                requireArity(args, 7);
                yield new Arguments.PrepareTarget(parseUuid(args[1]),
                        parseFiniteDouble(args[2], "x"), parseFiniteDouble(args[3], "y"),
                        parseFiniteDouble(args[4], "z"), parseFiniteFloat(args[5], "yaw"),
                        parseFiniteFloat(args[6], "pitch"));
            }
            case "commit" -> {
                requireArity(args, 4);
                yield new Arguments.Commit(parseUuid(args[1]), requireLoopbackHost(args[2]), parsePort(args[3]));
            }
            default -> throw new IllegalArgumentException("unknown operation");
        };
    }

    @Override
    public boolean execute(CommandSender sender, String label, String[] args) {
        if (!isAuthorized(sender)) {
            sender.sendMessage("Only the server console or an authorized operator may run this experiment");
            return true;
        }
        ShreddedPaperConfiguration config = ShreddedPaperConfiguration.get();
        if (config == null || config.loom == null || !config.loom.playerMigrationEnabled) {
            sender.sendMessage("LOOM_PLAYER_MIGRATION_FAILED: playerMigrationEnabled is not enabled");
            return true;
        }

        Arguments arguments;
        try {
            arguments = parseArguments(args);
        } catch (IllegalArgumentException exception) {
            String operation = args.length == 0 ? "unknown" : args[0];
            sender.sendMessage("LOOM_PLAYER_MIGRATION_FAILED operation=" + operation + " error=" + exception.getMessage());
            sender.sendMessage("Usage: " + USAGE);
            return true;
        }

        String operation = args[0];
        try {
            MinecraftServer server = ((CraftServer) sender.getServer()).getServer();
            if (arguments instanceof Arguments.Start start) {
                submit(sender, operation, LoomPlayerSession.start(server, start.name(), start.targetNode()));
            } else if (arguments instanceof Arguments.PrepareTarget prepare) {
                submit(sender, operation, LoomPlayerSession.prepareTarget(server, prepare.playerId(),
                        prepare.x(), prepare.y(), prepare.z(), prepare.yaw(), prepare.pitch()));
            } else if (arguments instanceof Arguments.Commit commit) {
                submitAll(sender, operation, LoomPlayerSession.commit(server, commit.playerId(), commit.host(), commit.port()));
            }
        } catch (RuntimeException exception) {
            logFailure(operation, exception);
            sender.sendMessage("LOOM_PLAYER_MIGRATION_FAILED operation=" + operation + "; see the server log");
        }
        return true;
    }

    private static void submit(CommandSender sender, String operation, CompletableFuture<String> future) {
        sender.sendMessage("LOOM_PLAYER_MIGRATION submitted asynchronous operation=" + operation);
        future.whenComplete((message, failure) -> {
            if (failure != null) {
                logFailure(operation, failure);
                sender.sendMessage("LOOM_PLAYER_MIGRATION_FAILED operation=" + operation + "; see the server log");
            } else {
                LOGGER.info("{}", message);
            }
        });
    }

    private static void submitAll(CommandSender sender, String operation, CompletableFuture<List<String>> future) {
        sender.sendMessage("LOOM_PLAYER_MIGRATION submitted asynchronous operation=" + operation);
        future.whenComplete((messages, failure) -> {
            if (failure != null) {
                logFailure(operation, failure);
                sender.sendMessage("LOOM_PLAYER_MIGRATION_FAILED operation=" + operation + "; see the server log");
            } else {
                for (String message : messages) {
                    LOGGER.info("{}", message);
                }
            }
        });
    }

    private static void logFailure(String operation, Throwable failure) {
        LOGGER.error("LOOM_PLAYER_MIGRATION_FAILED operation={} error={}", operation, failure, failure);
    }

    private static void requireArity(String[] args, int expected) {
        if (args.length != expected) {
            throw new IllegalArgumentException("wrong argument count; usage: " + USAGE);
        }
    }

    private static UUID parseUuid(String value) {
        try {
            UUID uuid = UUID.fromString(value);
            if (!uuid.toString().equalsIgnoreCase(value)) {
                throw new IllegalArgumentException("UUID must use canonical 36-character form");
            }
            return uuid;
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("invalid player UUID: " + value, exception);
        }
    }

    private static double parseFiniteDouble(String value, String name) {
        try {
            double parsed = Double.parseDouble(value);
            if (!Double.isFinite(parsed)) {
                throw new IllegalArgumentException(name + " must be finite");
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be a number: " + value, exception);
        }
    }

    private static float parseFiniteFloat(String value, String name) {
        try {
            float parsed = Float.parseFloat(value);
            if (!Float.isFinite(parsed)) {
                throw new IllegalArgumentException(name + " must be finite");
            }
            return parsed;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be a number: " + value, exception);
        }
    }

    private static String requireLoopbackHost(String host) {
        return switch (host) {
            case "localhost", "127.0.0.1", "::1" -> host;
            default -> throw new IllegalArgumentException("commit host must be localhost, 127.0.0.1, or ::1");
        };
    }

    private static int parsePort(String value) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("port must be a canonical integer from 1 through 65535: " + value, exception);
        }
        if (port < 1 || port > 65535 || !Integer.toString(port).equals(value)) {
            throw new IllegalArgumentException("port must be a canonical integer from 1 through 65535: " + value);
        }
        return port;
    }
}
