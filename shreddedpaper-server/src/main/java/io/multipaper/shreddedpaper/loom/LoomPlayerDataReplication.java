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
import org.spigotmc.SpigotConfig;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/** Replicates complete player-data snapshots for reconnect after a node failure. */
public final class LoomPlayerDataReplication implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    private static volatile LoomPlayerDataReplication instance;

    private final String nodeId;
    private final PlayerSessionClient client;
    private final ExecutorService publishExecutor;
    private final ExecutorService restoreExecutor;
    private final ConcurrentHashMap<UUID, ReentrantLock> playerLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, AtomicLong> playerGenerations = new ConcurrentHashMap<>();
    private volatile boolean closed;

    private LoomPlayerDataReplication(String nodeId, PlayerSessionClient client,
                                     ExecutorService publishExecutor, ExecutorService restoreExecutor) {
        this.nodeId = nodeId;
        this.client = client;
        this.publishExecutor = publishExecutor;
        this.restoreExecutor = restoreExecutor;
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
            ExecutorService publishExecutor = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "loom-player-data-publish-" + THREAD_IDS.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });
            ExecutorService restoreExecutor = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "loom-player-data-restore-" + THREAD_IDS.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });
            instance = new LoomPlayerDataReplication(config.nodeId, client, publishExecutor, restoreExecutor);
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
        final MinecraftServer server = player.level().getServer();
        final Path playerDataFile = playerDataFile(server, playerId);
        if (SpigotConfig.disablePlayerDataSaving) {
            LOGGER.warn("LOOM_PLAYER_DATA_CAPTURE_SKIPPED player={} reason=disable-player-data-saving", playerId);
            return;
        }
        if (SpigotConfig.disableStatSaving || SpigotConfig.disableAdvancementSaving) {
            LOGGER.warn("LOOM_PLAYER_DATA_CAPTURE_SKIPPED player={} reason=disable-stat-or-advancement-saving", playerId);
            return;
        }
        final long generation = runtime.playerGeneration(playerId).get();
        final LoomPlayerSnapshot snapshot;
        final byte[] encoded;
        final String checksum;
        try {
            // PlayerList.save already wrote player data, stats and advancements synchronously.
            snapshot = LoomPlayerSnapshot.captureFromFiles(playerId, playerDataFile,
                    statsFile(server, playerId), advancementsFile(server, playerId));
            encoded = snapshot.encode();
            checksum = sha256Hex(encoded);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_CAPTURE_FAILED player={} error={}", playerId, failure.toString(), failure);
            return;
        }
        runtime.submitPublish(() -> {
            ReentrantLock lock = runtime.playerLock(playerId);
            lock.lock();
            try {
                if (runtime.playerGeneration(playerId).get() != generation) {
                    LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=stale_capture generation={}",
                            playerId, generation);
                    return;
                }
                PlayerDataView published = runtime.client.putPlayerData(playerId, encoded, checksum);
                try {
                    writeMarker(playerDataFile, playerId, published.version(), published.snapshotChecksum(),
                            published.sourceNodeId());
                } catch (IOException markerFailure) {
                    LOGGER.warn("LOOM_PLAYER_DATA_MARKER_WRITE_FAILED player={} error={}", playerId,
                            markerFailure.toString(), markerFailure);
                }
                LOGGER.info("LOOM_PLAYER_DATA_PUBLISHED player={} version={} source={} size={} checksum={}",
                        playerId, published.version(), published.sourceNodeId(), encoded.length, checksum);
            } catch (RuntimeException failure) {
                LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} error={}", playerId, failure.toString(), failure);
            } finally {
                lock.unlock();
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
            barrier = runtime.publishExecutor.submit(() -> { });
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

    /** Restores a newer snapshot before the login reads player files. */
    static CompletableFuture<Void> restoreForLogin(MinecraftServer server, UUID playerId) {
        LoomPlayerDataReplication runtime = instance;
        if (runtime == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (runtime.closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("Loom player-data replication is closed"));
        }
        return runtime.submitRestore(() -> {
            ReentrantLock lock = runtime.playerLock(playerId);
            lock.lock();
            try {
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
                final Path dataFile = playerDataFile(server, playerId);
                final Path statsFile = statsFile(server, playerId);
                final Path advancementsFile = advancementsFile(server, playerId);
                final AppliedVersion applied = readAppliedVersion(dataFile, playerId);
                if (applied != null && applied.version() >= remote.version() && Files.isRegularFile(dataFile)) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=applied_version appliedVersion={} remoteVersion={}",
                            playerId, applied.version(), remote.version());
                    return;
                }
                if (remote.sourceNodeId().equals(runtime.nodeId) && Files.isRegularFile(dataFile)) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=local_source version={}",
                            playerId, remote.version());
                    return;
                }
                final LocalBackup backup;
                try {
                    backup = backupLocalFiles(dataFile, statsFile, advancementsFile, playerId, remote.version());
                } catch (IOException failure) {
                    throw new IllegalStateException("failed to back up local player data before restore", failure);
                }
                try {
                    LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.decode(remote.snapshot(), playerId);
                    snapshot.restore(dataFile, statsFile, advancementsFile);
                    writeMarker(dataFile, playerId, remote.version(), remote.snapshotChecksum(), remote.sourceNodeId());
                } catch (IOException | RuntimeException failure) {
                    try {
                        restoreLocalBackup(backup, dataFile, statsFile, advancementsFile);
                    } catch (IOException rollbackFailure) {
                        failure.addSuppressed(rollbackFailure);
                        LOGGER.error("LOOM_PLAYER_DATA_RESTORE_ROLLBACK_FAILED player={} backup={} error={}",
                                playerId, backup.directory(), rollbackFailure.toString(), rollbackFailure);
                    }
                    throw new IllegalStateException("failed to restore replicated player data", failure);
                }
                runtime.playerGeneration(playerId).incrementAndGet();
                LOGGER.info("LOOM_PLAYER_DATA_RESTORED player={} version={} source={} size={} checksum={}",
                        playerId, remote.version(), remote.sourceNodeId(), remote.snapshotSize(), remote.snapshotChecksum());
            } finally {
                lock.unlock();
            }
        });
    }

    private CompletableFuture<Void> submitPublish(Runnable task) {
        return submit(publishExecutor, task);
    }

    private CompletableFuture<Void> submitRestore(Runnable task) {
        return submit(restoreExecutor, task);
    }

    private ReentrantLock playerLock(UUID playerId) {
        return playerLocks.computeIfAbsent(playerId, ignored -> new ReentrantLock());
    }

    private AtomicLong playerGeneration(UUID playerId) {
        return playerGenerations.computeIfAbsent(playerId, ignored -> new AtomicLong());
    }

    private CompletableFuture<Void> submit(ExecutorService target, Runnable task) {
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("Loom player-data replication is closed"));
        }
        return CompletableFuture.runAsync(task, target);
    }

    private record AppliedVersion(long version, String checksum, String sourceNodeId) { }

    private record LocalBackup(Path directory, boolean playerData, boolean playerDataOld, boolean stats,
                               boolean advancements) { }

    private static Path playerDataFile(MinecraftServer server, UUID playerId) {
        PlayerDataStorage storage = server.getPlayerList().playerIo;
        return storage.getPlayerDir().toPath().resolve(playerId + ".dat");
    }

    private static Path playerDataOldFile(Path playerDataFile) {
        return playerDataFile.resolveSibling(playerDataFile.getFileName() + "_old");
    }

    private static Path statsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_STATS_DIR).resolve(playerId + ".json");
    }

    private static Path advancementsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR).resolve(playerId + ".json");
    }

    private static Path markerPath(Path playerDataFile, UUID playerId) {
        return playerDataFile.getParent().resolve(".loom-player-replication").resolve(playerId + ".properties");
    }

    private static AppliedVersion readAppliedVersion(Path playerDataFile, UUID playerId) {
        Path marker = markerPath(playerDataFile, playerId);
        if (!Files.isRegularFile(marker)) {
            return null;
        }
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(marker, StandardCharsets.UTF_8)) {
            properties.load(reader);
            long version = Long.parseLong(properties.getProperty("version", "0"));
            String checksum = properties.getProperty("checksum", "");
            String sourceNodeId = properties.getProperty("sourceNodeId", "");
            if (version <= 0 || checksum.isEmpty() || sourceNodeId.isEmpty()) {
                return null;
            }
            return new AppliedVersion(version, checksum, sourceNodeId);
        } catch (IOException | RuntimeException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_READ_FAILED player={} error={}", playerId, failure.toString(), failure);
            return null;
        }
    }

    private static void writeMarker(Path playerDataFile, UUID playerId, long version, String checksum,
                                    String sourceNodeId) throws IOException {
        Path marker = markerPath(playerDataFile, playerId);
        Files.createDirectories(marker.getParent());
        Properties properties = new Properties();
        properties.setProperty("version", Long.toString(version));
        properties.setProperty("checksum", checksum);
        properties.setProperty("sourceNodeId", sourceNodeId);
        Path temporary = Files.createTempFile(marker.getParent(), playerId.toString(), ".tmp");
        try {
            try (Writer writer = Files.newBufferedWriter(temporary, StandardCharsets.UTF_8)) {
                properties.store(writer, "Loom player data replication state");
            }
            try {
                Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException exception) {
                Files.move(temporary, marker, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static LocalBackup backupLocalFiles(Path dataFile, Path statsFile, Path advancementsFile,
                                                UUID playerId, long remoteVersion) throws IOException {
        Path dataDirectory = dataFile.getParent();
        Path directory = dataDirectory.resolve(".loom-player-backups")
                .resolve(playerId + "-v" + remoteVersion + "-" + System.currentTimeMillis());
        Files.createDirectories(directory);
        boolean playerData = copyIfExists(dataFile, directory.resolve(dataFile.getFileName()));
        boolean playerDataOld = copyIfExists(playerDataOldFile(dataFile),
                directory.resolve(playerDataOldFile(dataFile).getFileName()));
        boolean stats = copyIfExists(statsFile, directory.resolve("stats.json"));
        boolean advancements = copyIfExists(advancementsFile, directory.resolve("advancements.json"));
        return new LocalBackup(directory, playerData, playerDataOld, stats, advancements);
    }

    private static void restoreLocalBackup(LocalBackup backup, Path dataFile, Path statsFile,
                                           Path advancementsFile) throws IOException {
        restoreIfBackedUp(backup.playerData(), backup.directory().resolve(dataFile.getFileName()), dataFile);
        Path oldFile = playerDataOldFile(dataFile);
        restoreIfBackedUp(backup.playerDataOld(),
                backup.directory().resolve(oldFile.getFileName()), oldFile);
        restoreIfBackedUp(backup.stats(), backup.directory().resolve("stats.json"), statsFile);
        restoreIfBackedUp(backup.advancements(), backup.directory().resolve("advancements.json"),
                advancementsFile);
    }

    private static boolean copyIfExists(Path source, Path target) throws IOException {
        if (!Files.isRegularFile(source)) {
            return false;
        }
        Files.createDirectories(target.getParent());
        Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
        return true;
    }

    private static void restoreIfBackedUp(boolean existed, Path backup, Path target) throws IOException {
        if (!existed) {
            Files.deleteIfExists(target);
            return;
        }
        Files.createDirectories(target.getParent());
        Files.copy(backup, target, StandardCopyOption.REPLACE_EXISTING);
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
        shutdown(publishExecutor, "publish");
        shutdown(restoreExecutor, "restore");
        client.close();
    }

    private static void shutdown(ExecutorService executor, String label) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("Timed out draining Loom player-data {} tasks", label);
                executor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
            LOGGER.warn("Interrupted while stopping Loom player-data {} tasks", label, exception);
        }
    }
}
