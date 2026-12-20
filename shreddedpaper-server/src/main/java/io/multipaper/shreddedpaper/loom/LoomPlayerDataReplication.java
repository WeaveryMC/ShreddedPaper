package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.PlayerDataView;
import mc.weavery.loom.region.PlayerSessionClient;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.PlayerDataStorage;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/** Replicates complete player-data snapshots for reconnect after a node failure. */
public final class LoomPlayerDataReplication implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    private static volatile LoomPlayerDataReplication instance;

    private final String nodeId;
    private final PlayerSessionClient client;
    private final ExecutorService executor;
    private volatile boolean closed;

    private LoomPlayerDataReplication(String nodeId, PlayerSessionClient client, ExecutorService executor) {
        this.nodeId = nodeId;
        this.client = client;
        this.executor = executor;
    }

    public static boolean enabled() {
        return instance != null;
    }

    /** Must run after the configuration is loaded and before the first player can join. */
    public static void start(ShreddedPaperConfiguration.Loom config) {
        Objects.requireNonNull(config, "config");
        if (!config.playerDataReplicationEnabled) {
            return;
        }
        if (!config.enabled) {
            throw new IllegalStateException("loom.player-data-replication-enabled requires loom.enabled=true");
        }
        ShreddedPaperConfiguration configuration = ShreddedPaperConfiguration.get();
        if (configuration == null || configuration.optimizations == null) {
            throw new IllegalStateException("ShreddedPaper configuration is not loaded");
        }
        LoomPlayerSnapshot.requireSynchronousPlayerSaves(configuration.optimizations.writePlayerSavesAsync);
        synchronized (LoomPlayerDataReplication.class) {
            if (instance != null) {
                throw new IllegalStateException("Loom player-data replication is already initialized");
            }
            PlayerSessionClient client = new PlayerSessionClient(config.sidecarAddress, config.nodeId,
                    Duration.ofMillis(config.rpcTimeoutMillis));
            ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "loom-player-data-" + THREAD_IDS.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });
            instance = new LoomPlayerDataReplication(config.nodeId, client, executor);
        }
        LOGGER.info("LOOM_PLAYER_DATA_REPLICATION_ENABLED node={} sidecar={}", config.nodeId, config.sidecarAddress);
    }

    public static void closeRuntime() {
        LoomPlayerDataReplication runtime;
        synchronized (LoomPlayerDataReplication.class) {
            runtime = instance;
            instance = null;
        }
        if (runtime != null) {
            runtime.close();
        }
    }

    /** Called on the player save path after the vanilla files have been written. */
    public static void onPlayerSaved(ServerPlayer player) {
        LoomPlayerDataReplication runtime = instance;
        if (runtime == null || player == null || runtime.closed) {
            return;
        }
        final UUID playerId = player.getUUID();
        final LoomPlayerSnapshot snapshot;
        final byte[] encoded;
        final String checksum;
        try {
            snapshot = capture(player);
            encoded = snapshot.encode();
            checksum = sha256Hex(encoded);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_CAPTURE_FAILED player={} error={}", playerId, failure.toString(), failure);
            return;
        }
        runtime.submit(() -> {
            try {
                PlayerDataView published = runtime.client.putPlayerData(playerId, encoded, checksum);
                LOGGER.info("LOOM_PLAYER_DATA_PUBLISHED player={} version={} source={} size={}",
                        playerId, published.version(), published.sourceNodeId(), encoded.length);
            } catch (RuntimeException failure) {
                LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} error={}", playerId, failure.toString(), failure);
            }
        });
    }

    /** Waits until snapshots queued before this call have completed their publish attempt. */
    public static void awaitPublished(long timeoutMillis) {
        LoomPlayerDataReplication runtime = instance;
        if (runtime == null || runtime.closed) {
            return;
        }
        final Future<?> barrier;
        try {
            barrier = runtime.executor.submit(() -> { });
        } catch (RejectedExecutionException ignored) {
            return;
        }
        try {
            barrier.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for replicated player data publication", exception);
        } catch (TimeoutException exception) {
            barrier.cancel(false);
            throw new IllegalStateException("timed out waiting for replicated player data publication", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("failed while waiting for replicated player data publication", exception.getCause());
        }
    }

    /** Restores a newer snapshot from another node before the login reads player files. */
    static CompletableFuture<Void> restoreForLogin(MinecraftServer server, UUID playerId) {
        LoomPlayerDataReplication runtime = instance;
        if (runtime == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (runtime.closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("Loom player-data replication is closed"));
        }
        return runtime.submit(() -> {
            final PlayerDataView remote;
            try {
                remote = runtime.client.getPlayerData(playerId);
            } catch (StatusRuntimeException failure) {
                if (failure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=no_remote_snapshot", playerId);
                    return;
                }
                throw failure;
            }
            if (remote.sourceNodeId().equals(runtime.nodeId)) {
                LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=local_source version={}",
                        playerId, remote.version());
                return;
            }
            final LoomPlayerSnapshot snapshot;
            try {
                snapshot = LoomPlayerSnapshot.decode(remote.snapshot(), playerId);
                snapshot.restore(playerDataFile(server, playerId), statsFile(server, playerId),
                        advancementsFile(server, playerId));
            } catch (IOException failure) {
                throw new IllegalStateException("failed to restore replicated player data", failure);
            }
            LOGGER.info("LOOM_PLAYER_DATA_RESTORED player={} version={} source={} size={}",
                    playerId, remote.version(), remote.sourceNodeId(), remote.snapshotSize());
        });
    }

    private CompletableFuture<Void> submit(Runnable task) {
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("Loom player-data replication is closed"));
        }
        return CompletableFuture.runAsync(task, executor);
    }

    private static LoomPlayerSnapshot capture(ServerPlayer player) throws IOException {
        MinecraftServer server = player.level().getServer();
        UUID playerId = player.getUUID();
        return LoomPlayerSnapshot.capture(player, playerDataFile(server, playerId),
                statsFile(server, playerId), advancementsFile(server, playerId));
    }

    private static Path playerDataFile(MinecraftServer server, UUID playerId) {
        PlayerDataStorage storage = server.getPlayerList().playerIo;
        return storage.getPlayerDir().toPath().resolve(playerId + ".dat");
    }

    private static Path statsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_STATS_DIR).resolve(playerId + ".json");
    }

    private static Path advancementsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR).resolve(playerId + ".json");
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("Timed out draining Loom player-data replication tasks");
                executor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
            LOGGER.warn("Interrupted while stopping Loom player-data replication", exception);
        }
        client.close();
    }
}
