package io.multipaper.shreddedpaper.commands;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.loom.LoomCheckpointProbe;
import io.multipaper.shreddedpaper.loom.LoomRegionRuntime;
import io.multipaper.shreddedpaper.region.LevelChunkRegion;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionId;

/** Explicit operator-only smoke test for the actual Region tick path. */
public final class LoomTickProbeCommand extends Command {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final AtomicLong COMPLETED_TICKS = new AtomicLong();

    public LoomTickProbeCommand() {
        super("loom-tick-probe", "Exercise the Loom Region tick guard",
                "/loom-tick-probe [region-x region-z [iterations [run-id]]]", List.of());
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
        int regionX = 0;
        int regionZ = 0;
        int iterations = 1;
        try {
            if (args.length >= 2) {
                regionX = Integer.parseInt(args[0]);
                regionZ = Integer.parseInt(args[1]);
            }
            if (args.length >= 3) {
                iterations = Integer.parseInt(args[2]);
            }
        } catch (NumberFormatException exception) {
            sender.sendMessage("Region coordinates and iteration count must be integers");
            return true;
        }
        final String probeId = args.length == 4 ? args[3] : "default";
        if (args.length > 4 || iterations < 1 || iterations > 1000) {
            sender.sendMessage("Usage: loom-tick-probe [region-x region-z [iterations 1..1000 [run-id]]]");
            return true;
        }
        if (!probeId.matches("[A-Za-z0-9._-]{1,32}")) {
            sender.sendMessage("run-id must contain only letters, digits, dot, underscore or dash (max 32 chars)");
            return true;
        }
        ServerLevel level = ((CraftServer) console.getServer()).getServer().overworld();
        RegionPos position = new RegionPos(regionX, regionZ);
        LevelChunkRegion region = level.getChunkSource().tickingRegions.getOrCreate(position);
        io.multipaper.shreddedpaper.threading.ShreddedPaperChunkTicker ticker = level.getChunkSource().getShreddedPaperChunkTicker();
        LoomRegionRuntime runtime = LoomRegionRuntime.get();
        if (runtime == null) {
            sender.sendMessage("Loom is enabled but its Region runtime is unavailable");
            return true;
        }
        final int iterationCount = iterations;
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        List<java.util.concurrent.CompletableFuture<Void>> ticks = new ArrayList<>();
        AtomicBoolean loadStarted = new AtomicBoolean();
        runtime.awaitWritable(WorldUtil.getWorldName(level), position)
                .thenCompose(ignored -> {
                    loadStarted.set(true);
                    return LoomCheckpointProbe.loadAndHold(level, position, ticket);
                }).thenRun(() -> {
            for (int iteration = 1; iteration <= iterationCount; iteration++) {
                final int currentIteration = iteration;
                Runnable tickStarted = () -> {
                    Lease lease = currentLease(level, position);
                    LOGGER.info("LOOM_TICK_PROBE started world={} region={} probe={} iteration={} owner={} epoch={} "
                                    + "expiresAtMs={} nanoTime={} unixTimeNanos={}",
                            WorldUtil.getWorldName(level), position, probeId, currentIteration,
                            lease == null ? "pending" : lease.owner(), lease == null ? 0L : lease.epoch(),
                            lease == null ? 0L : lease.expiresAt().toEpochMilli(), System.nanoTime(), wallTimeNanos());
                    awaitTickProbeBarrier(probeId, currentIteration);
                };
                Runnable tickCompleted = () -> {
                    long count = COMPLETED_TICKS.incrementAndGet();
                    Lease lease = currentLease(level, position);
                    LOGGER.info("LOOM_TICK_PROBE completed world={} region={} probe={} iteration={} count={} owner={} "
                                    + "epoch={} expiresAtMs={} nanoTime={} unixTimeNanos={}",
                            WorldUtil.getWorldName(level), position, probeId, currentIteration, count,
                            lease == null ? "pending" : lease.owner(), lease == null ? 0L : lease.epoch(),
                            lease == null ? 0L : lease.expiresAt().toEpochMilli(), System.nanoTime(), wallTimeNanos());
                };
                java.util.concurrent.CompletableFuture<Void> tick =
                        ticker.tickRegionForTest(level, region, tickStarted, tickCompleted);
                tick.whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.error("LOOM_TICK_PROBE failed world={} region={} probe={} iteration={} nanoTime={}: {}",
                                WorldUtil.getWorldName(level), position, probeId, currentIteration, System.nanoTime(),
                                error.toString());
                    }
                });
                ticks.add(tick);
            }
        }).thenCompose(ignored -> java.util.concurrent.CompletableFuture.allOf(ticks.toArray(java.util.concurrent.CompletableFuture[]::new)))
                .whenComplete((ignored, error) -> {
                    // An admission failure before load owns no ticket. In particular, never queue a
                    // release on an unassigned Region whose scheduler may intentionally never tick.
                    java.util.concurrent.CompletableFuture<Void> release = loadStarted.get()
                            ? LoomCheckpointProbe.release(level, position, ticket)
                            : java.util.concurrent.CompletableFuture.completedFuture(null);
                    release.whenComplete((releaseIgnored, releaseError) -> {
                        if (error != null) {
                            try {
                                runtime.stopTicking(WorldUtil.getWorldName(level), position);
                                level.getChunkSource().tickingRegions.remove(position);
                            } catch (RuntimeException cleanupError) {
                                error.addSuppressed(cleanupError);
                            }
                            LOGGER.error("LOOM_TICK_PROBE failed world={} region={} probe={}: {}",
                                    WorldUtil.getWorldName(level), position, probeId, error);
                        }
                        if (releaseError != null) {
                            LOGGER.error("LOOM_TICK_PROBE ticket release failed world={} region={} probe={}: {}",
                                    WorldUtil.getWorldName(level), position, probeId, releaseError);
                        }
                    });
                });
        sender.sendMessage("Submitted " + iterationCount + " asynchronous Region tick probe(s) for "
                + WorldUtil.getWorldName(level) + " " + position + " probe=" + probeId
                + "; wait for post-admission completion logs");
        return true;
    }

    /** Explicit two-JVM test rendezvous; never enabled unless both environment variables are set. */
    private static void awaitTickProbeBarrier(String probeId, int iteration) {
        String barrierRun = System.getenv("LOOM_TICK_PROBE_BARRIER_RUN");
        String barrierDirectory = System.getenv("LOOM_TICK_PROBE_BARRIER_DIR");
        if (iteration != 1 || barrierRun == null || barrierDirectory == null || !probeId.equals(barrierRun)) {
            return;
        }
        int expectedParties = Integer.parseInt(System.getenv().getOrDefault("LOOM_TICK_PROBE_BARRIER_PARTIES", "2"));
        if (expectedParties < 2 || expectedParties > 16) {
            throw new IllegalStateException("tick probe barrier parties must be between 2 and 16");
        }
        String nodeId = ShreddedPaperConfiguration.get().loom.nodeId;
        String encodedNode = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(nodeId.getBytes(StandardCharsets.UTF_8));
        Path directory = Path.of(barrierDirectory);
        long deadline = System.nanoTime() + 15_000_000_000L;
        try {
            Files.createDirectories(directory);
            Files.createFile(directory.resolve(probeId + "-" + encodedNode + ".ready"));
            while (true) {
                int ready = 0;
                try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, probeId + "-*.ready")) {
                    for (Path ignored : files) {
                        ready++;
                    }
                }
                if (ready >= expectedParties) {
                    LOGGER.info("LOOM_TICK_PROBE barrier released probe={} iteration={} ready={} nanoTime={}",
                            probeId, iteration, ready, System.nanoTime());
                    return;
                }
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("timed out waiting for " + expectedParties
                            + " admitted tick probes at " + directory + "; ready=" + ready);
                }
                Thread.sleep(10);
            }
        } catch (IOException exception) {
            throw new IllegalStateException("tick probe barrier I/O failed at " + directory, exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted at the tick probe barrier", exception);
        }
    }

    private static long wallTimeNanos() {
        Instant now = Instant.now();
        return Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
    }

    private static Lease currentLease(ServerLevel level, RegionPos position) {
        io.multipaper.shreddedpaper.loom.LoomRegionRuntime runtime = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();
        if (runtime == null) {
            return null;
        }
        return runtime.leases().get(new RegionId(WorldUtil.getWorldName(level), position.x, position.z));
    }
}
