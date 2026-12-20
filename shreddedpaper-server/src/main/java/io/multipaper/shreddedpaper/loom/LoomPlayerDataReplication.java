package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.PlayerDataQueryView;
import mc.weavery.loom.region.PlayerDataRecordView;
import mc.weavery.loom.region.PlayerDataView;
import mc.weavery.loom.region.PlayerSessionClient;
import mc.weavery.loom.region.PlayerSessionView;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.PlayerDataStorage;
import org.slf4j.Logger;
import org.spigotmc.SpigotConfig;

import java.io.IOException;
import java.io.Reader;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;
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
import java.util.concurrent.locks.ReentrantLock;

/** Replicates complete player-data snapshots for reconnect after a node failure. */
public final class LoomPlayerDataReplication implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    static final int DEFAULT_BACKUP_RETENTION = 5;
    static final int MAX_BACKUP_RETENTION = 50;
    private static final Pattern MARKER_CHECKSUM_PATTERN = Pattern.compile("[0-9a-f]{64}");
    private static final AtomicLong RESOURCE_SEQUENCE = new AtomicLong();
    private static volatile LoomPlayerDataReplication instance;

    private final String nodeId;
    private final PlayerSessionClient client;
    private final ExecutorService publishExecutor;
    private final ExecutorService restoreExecutor;
    private final ConcurrentHashMap<UUID, ReentrantLock> playerLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, AtomicLong> playerGenerations = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, PlayerReplicationState> playerStates = new ConcurrentHashMap<>();
    private final boolean restoreFallbackEnabled;
    private final int backupRetention;
    private volatile boolean closed;

    private LoomPlayerDataReplication(String nodeId, PlayerSessionClient client,
                                     ExecutorService publishExecutor, ExecutorService restoreExecutor,
                                     boolean restoreFallbackEnabled, int backupRetention) {
        this.nodeId = nodeId;
        this.client = client;
        this.publishExecutor = publishExecutor;
        this.restoreExecutor = restoreExecutor;
        this.restoreFallbackEnabled = restoreFallbackEnabled;
        this.backupRetention = sanitizeBackupRetention(backupRetention);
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
        if (config.playerMigrationEnabled) {
            throw new IllegalStateException("loom.player-data-replication-enabled cannot be combined with loom.player-migration-enabled; "
                    + "choose one player-session join path");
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
            instance = new LoomPlayerDataReplication(config.nodeId, client, publishExecutor, restoreExecutor,
                    config.playerDataRestoreFallbackEnabled, config.playerDataBackupRetention);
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
        final PlayerReplicationState state = runtime.playerStates.get(playerId);
        if (state == null) {
            LOGGER.warn("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=no_session_ownership", playerId);
            return;
        }
        if (state.fenced()) {
            LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=fenced", playerId);
            return;
        }
        final long generation = runtime.playerGeneration(playerId).get();
        final String regionWorld;
        final int regionX;
        final int regionZ;
        final LoomPlayerSnapshot snapshot;
        final byte[] encoded;
        final String checksum;
        try {
            regionWorld = WorldUtil.getWorldName(player.level());
            RegionPos region = RegionPos.forChunk(player.chunkPosition());
            regionX = region.x;
            regionZ = region.z;
            // PlayerList.save already wrote player data, stats and advancements synchronously.
            snapshot = LoomPlayerSnapshot.captureFromFiles(playerId, playerDataFile,
                    statsFile(server, playerId), advancementsFile(server, playerId));
            encoded = snapshot.encode();
            checksum = sha256Hex(encoded);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_CAPTURE_FAILED player={} error={}", playerId, failure.toString(), failure);
            return;
        }
        final boolean statsPresent = snapshot.stats() != null;
        final boolean advancementsPresent = snapshot.advancements() != null;
        runtime.submitPublish(() -> {
            ReentrantLock lock = runtime.playerLock(playerId);
            lock.lock();
            try {
                PlayerReplicationState currentState = runtime.playerStates.get(playerId);
                if (currentState == null) {
                    LOGGER.warn("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=no_session_ownership", playerId);
                    return;
                }
                if (currentState.fenced()) {
                    LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=fenced", playerId);
                    return;
                }
                if (runtime.playerGeneration(playerId).get() != generation) {
                    LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=stale_capture generation={}",
                            playerId, generation);
                    return;
                }
                runtime.publishSnapshot(playerId, playerDataFile, encoded, checksum, statsPresent,
                        advancementsPresent, regionWorld, regionX, regionZ, generation, currentState);
            } finally {
                lock.unlock();
            }
        });
    }

    /**
     * Publishes one captured snapshot with the current session epoch, the last observed version
     * as a compare-and-set expectation, and the player's required Region. Only an ABORTED
     * version conflict may refresh the observed version and retry once; a FAILED_PRECONDITION
     * fence or PERMISSION_DENIED Region authorization failure stops all further publication for
     * the player until a later login re-establishes ownership.
     */
    private void publishSnapshot(UUID playerId, Path playerDataFile, byte[] encoded, String checksum,
                                 boolean statsPresent, boolean advancementsPresent,
                                 String regionWorld, int regionX, int regionZ, long generation,
                                 PlayerReplicationState state) {
        final long sessionEpoch = state.sessionEpoch();
        final long expectedVersion = state.knownVersion();
        if (sessionEpoch <= 0L) {
            state.fence();
            LOGGER.error("LOOM_PLAYER_DATA_FENCED player={} reason=missing_session_epoch", playerId);
            return;
        }
        try {
            PlayerDataView published = client.putPlayerData(playerId, sessionEpoch, expectedVersion, encoded,
                    checksum, regionWorld, regionX, regionZ);
            recordPublished(playerId, playerDataFile, encoded, checksum, statsPresent, advancementsPresent,
                    published, state, false);
        } catch (StatusRuntimeException failure) {
            Status.Code code = failure.getStatus().getCode();
            PublishFailure decision = classifyPublishFailure(failure);
            if (decision == PublishFailure.VERSION_CONFLICT) {
                handleVersionConflict(playerId, playerDataFile, encoded, checksum, statsPresent, advancementsPresent,
                        regionWorld, regionX, regionZ, generation, state, expectedVersion);
            } else if (decision == PublishFailure.FENCED) {
                state.fence();
                LOGGER.error("LOOM_PLAYER_DATA_FENCED player={} sessionEpoch={} expectedVersion={} code={} error={}",
                        playerId, sessionEpoch, expectedVersion, code, failure.getMessage(), failure);
            } else {
                LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} sessionEpoch={} expectedVersion={} code={} error={}",
                        playerId, sessionEpoch, expectedVersion, code, failure.getMessage(), failure);
            }
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} sessionEpoch={} expectedVersion={} error={}",
                    playerId, sessionEpoch, expectedVersion, failure.toString(), failure);
        }
    }

    private void handleVersionConflict(UUID playerId, Path playerDataFile, byte[] encoded, String checksum,
                                       boolean statsPresent, boolean advancementsPresent,
                                       String regionWorld, int regionX, int regionZ, long generation,
                                       PlayerReplicationState state, long expectedVersion) {
        if (playerGeneration(playerId).get() != generation) {
            LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_SKIPPED player={} reason=stale_capture generation={} conflictExpectedVersion={}",
                    playerId, generation, expectedVersion);
            return;
        }
        final PlayerDataQueryView query;
        try {
            query = client.queryPlayerData(playerId);
        } catch (StatusRuntimeException refreshFailure) {
            Status.Code code = refreshFailure.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                state.fence();
                LOGGER.error("LOOM_PLAYER_DATA_FENCED player={} reason=player_data_missing_on_conflict code={} error={}",
                        playerId, code, refreshFailure.getMessage(), refreshFailure);
            } else {
                LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} reason=version_conflict_refresh_failed code={} error={}",
                        playerId, code, refreshFailure.getMessage(), refreshFailure);
            }
            return;
        } catch (RuntimeException refreshFailure) {
            LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} reason=version_conflict_refresh_failed error={}",
                    playerId, refreshFailure.toString(), refreshFailure);
            return;
        }
        if (!query.hasSession() || query.sessionState() != PlayerSessionView.State.ACTIVE
                || !query.currentOwnerNodeId().equals(nodeId)
                || query.currentSessionEpoch() != state.sessionEpoch()) {
            state.fence();
            LOGGER.error("LOOM_PLAYER_DATA_FENCED player={} reason=ownership_changed_on_conflict currentState={} currentOwner={} currentEpoch={} localEpoch={}",
                    playerId, query.sessionState(), query.currentOwnerNodeId(), query.currentSessionEpoch(),
                    state.sessionEpoch());
            return;
        }
        final long refreshedVersion = query.record().version();
        state.remember(query.currentSessionEpoch(), refreshedVersion);
        LOGGER.info("LOOM_PLAYER_DATA_PUBLISH_RETRY player={} sessionEpoch={} expectedVersion={} conflictExpectedVersion={}",
                playerId, query.currentSessionEpoch(), refreshedVersion, expectedVersion);
        try {
            PlayerDataView published = client.putPlayerData(playerId, query.currentSessionEpoch(), refreshedVersion,
                    encoded, checksum, regionWorld, regionX, regionZ);
            recordPublished(playerId, playerDataFile, encoded, checksum, statsPresent, advancementsPresent,
                    published, state, true);
        } catch (StatusRuntimeException retryFailure) {
            Status.Code code = retryFailure.getStatus().getCode();
            if (classifyPublishFailure(retryFailure) == PublishFailure.FENCED) {
                state.fence();
                LOGGER.error("LOOM_PLAYER_DATA_FENCED player={} reason=fenced_after_retry sessionEpoch={} code={} error={}",
                        playerId, query.currentSessionEpoch(), code, retryFailure.getMessage(), retryFailure);
            } else {
                LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} retry=true sessionEpoch={} code={} error={}",
                        playerId, query.currentSessionEpoch(), code, retryFailure.getMessage(), retryFailure);
            }
        } catch (RuntimeException retryFailure) {
            LOGGER.error("LOOM_PLAYER_DATA_PUBLISH_FAILED player={} retry=true error={}",
                    playerId, retryFailure.toString(), retryFailure);
        }
    }

    private void recordPublished(UUID playerId, Path playerDataFile, byte[] encoded, String checksum,
                                 boolean statsPresent, boolean advancementsPresent,
                                 PlayerDataView published, PlayerReplicationState state, boolean retry) {
        try {
            writeMarker(playerDataFile, playerId, published.version(), published.snapshotChecksum(),
                    published.sourceNodeId(), statsPresent, advancementsPresent);
        } catch (IOException markerFailure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_WRITE_FAILED player={} error={}", playerId,
                    markerFailure.toString(), markerFailure);
        }
        state.published(published.sessionEpoch(), published.version());
        LOGGER.info("LOOM_PLAYER_DATA_PUBLISHED player={} version={} source={} owner={} sessionEpoch={} size={} checksum={} retry={} region={},{},{}",
                playerId, published.version(), published.sourceNodeId(), published.ownerNodeId(),
                published.sessionEpoch(), encoded.length, checksum, retry, published.regionWorld(),
                published.regionX(), published.regionZ());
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
                final PlayerSessionView session;
                try {
                    session = ensureSessionOwnership(runtime.client, runtime.nodeId, playerId);
                } catch (RuntimeException failure) {
                    LOGGER.error("LOOM_PLAYER_DATA_LOGIN_FENCED player={} error={}", playerId,
                            failure.toString(), failure);
                    throw failure;
                }
                final long sessionEpoch = session.sessionEpoch();
                final Path dataFile = playerDataFile(server, playerId);
                final Path statsFile = statsFile(server, playerId);
                final Path advancementsFile = advancementsFile(server, playerId);
                final PlayerDataView remote;
                try {
                    remote = runtime.client.getPlayerData(playerId, sessionEpoch);
                } catch (StatusRuntimeException failure) {
                    if (failure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                        LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=no_remote_snapshot sessionEpoch={}",
                                playerId, sessionEpoch);
                        runtime.recordOwnership(playerId, sessionEpoch, 0L);
                        return;
                    }
                    LOGGER.error("LOOM_PLAYER_DATA_LOGIN_FENCED player={} sessionEpoch={} code={} error={}",
                            playerId, sessionEpoch, failure.getStatus().getCode(), failure.getMessage(), failure);
                    throw failure;
                } catch (RuntimeException failure) {
                    handleInvalidRemoteSnapshot(runtime, playerId, sessionEpoch, dataFile, statsFile, advancementsFile, failure);
                    return;
                }
                final MarkerCheck marker = inspectMarker(dataFile, statsFile, advancementsFile, playerId);
                if (localMarkerCoversRemote(marker, remote)) {
                    final AppliedVersion applied = marker.applied();
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=applied_version appliedVersion={} appliedChecksum={} appliedSource={} remoteVersion={} remoteChecksum={} remoteSource={} sessionEpoch={}",
                            playerId, applied.version(), applied.checksum(), applied.sourceNodeId(),
                            remote.version(), remote.snapshotChecksum(), remote.sourceNodeId(), sessionEpoch);
                    runtime.recordOwnership(playerId, sessionEpoch, remote.version());
                    return;
                }
                if (marker.state() == MarkerState.VALID && marker.applied().version() == remote.version()) {
                    final AppliedVersion applied = marker.applied();
                    LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason=remote_metadata_mismatch appliedVersion={} appliedChecksum={} appliedSource={} remoteVersion={} remoteChecksum={} remoteSource={}",
                            playerId, applied.version(), applied.checksum(), applied.sourceNodeId(),
                            remote.version(), remote.snapshotChecksum(), remote.sourceNodeId());
                }
                final RestoreOutcome outcome;
                try {
                    outcome = restoreRemoteSnapshot(playerId, runtime.client, dataFile, statsFile, advancementsFile,
                            remote, sessionEpoch, runtime.restoreFallbackEnabled, runtime.backupRetention);
                } catch (IOException | RuntimeException failure) {
                    LOGGER.error("LOOM_PLAYER_DATA_RESTORE_FAILED player={} sessionEpoch={} version={} source={} error={}",
                            playerId, sessionEpoch, remote.version(), remote.sourceNodeId(), failure.toString(), failure);
                    throw new IllegalStateException("failed to restore replicated player data", failure);
                }
                if (outcome.filesRestored()) {
                    runtime.playerGeneration(playerId).incrementAndGet();
                }
                runtime.recordOwnership(playerId, sessionEpoch, remote.version());
                if (outcome.filesRestored()) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORED player={} version={} source={} size={} checksum={} sessionEpoch={} fallback={}",
                            playerId, outcome.appliedVersion(), outcome.sourceNodeId(), outcome.appliedSize(),
                            outcome.checksum(), sessionEpoch, outcome.fallback());
                } else {
                    LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason={} remoteVersion={} sessionEpoch={}",
                            playerId, outcome.fallback(), remote.version(), sessionEpoch);
                }
            } finally {
                lock.unlock();
            }
        });
    }

    /**
     * Handles a snapshot rejected by the client-side checksum/record validation before the raw
     * bytes reach this class. The corrupt bytes are not available to quarantine here, but the
     * configured fallback can still restore the authority previous version or preserve local
     * files instead of disconnecting the player forever.
     */
    private static void handleInvalidRemoteSnapshot(LoomPlayerDataReplication runtime, UUID playerId,
                                                    long sessionEpoch, Path dataFile, Path statsFile,
                                                    Path advancementsFile, RuntimeException failure) {
        LOGGER.error("LOOM_PLAYER_DATA_REMOTE_SNAPSHOT_INVALID player={} sessionEpoch={} error={}",
                playerId, sessionEpoch, failure.toString(), failure);
        if (!runtime.restoreFallbackEnabled) {
            throw failure;
        }
        final PlayerDataQueryView query;
        try {
            query = runtime.client.queryPlayerData(playerId);
        } catch (RuntimeException queryFailure) {
            LOGGER.error("LOOM_PLAYER_DATA_REMOTE_METADATA_FAILED player={} sessionEpoch={} error={}",
                    playerId, sessionEpoch, queryFailure.toString(), queryFailure);
            throw failure;
        }
        final PlayerDataRecordView record = query.record();
        LOGGER.warn("LOOM_PLAYER_DATA_SNAPSHOT_QUARANTINE_SKIPPED player={} version={} reason=snapshot_bytes_unavailable",
                playerId, record.version());
        PlayerDataView metadata = new PlayerDataView(record.formatVersion(), playerId, record.version(),
                record.sourceNodeId(), record.ownerNodeId(), record.sessionEpoch(), record.snapshotChecksum(),
                record.snapshotSize(), record.previousVersion(), record.previousChecksum(), record.regionWorld(),
                record.regionX(), record.regionZ(), new byte[0]);
        final RestoreOutcome outcome;
        try {
            outcome = restoreFallback(playerId, runtime.client, dataFile, statsFile, advancementsFile, metadata,
                    sessionEpoch, true, runtime.backupRetention, null, failure);
        } catch (IOException | RuntimeException fallbackFailure) {
            LOGGER.error("LOOM_PLAYER_DATA_RESTORE_FAILED player={} sessionEpoch={} version={} source={} error={}",
                    playerId, sessionEpoch, record.version(), record.sourceNodeId(), fallbackFailure.toString(),
                    fallbackFailure);
            throw new IllegalStateException("failed to restore replicated player data", fallbackFailure);
        }
        if (outcome.filesRestored()) {
            runtime.playerGeneration(playerId).incrementAndGet();
        }
        runtime.recordOwnership(playerId, sessionEpoch, record.version());
        if (outcome.filesRestored()) {
            LOGGER.info("LOOM_PLAYER_DATA_RESTORED player={} version={} source={} size={} checksum={} sessionEpoch={} fallback={}",
                    playerId, outcome.appliedVersion(), outcome.sourceNodeId(), outcome.appliedSize(),
                    outcome.checksum(), sessionEpoch, outcome.fallback());
        } else {
            LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason={} remoteVersion={} sessionEpoch={}",
                    playerId, outcome.fallback(), record.version(), sessionEpoch);
        }
    }

    /**
     * Ensures this node owns the player session before any replicated player data is read.
     * A new player (no session and no player-data record) acquires a fresh ACTIVE session;
     * a missing session with published player data requires an authority-verified Claim with
     * the recorded player Region; a session owned by another node requires an
     * authority-verified Takeover with the recorded Region; migration transfer states,
     * regionless records and takeover/claim failures fail closed.
     */
    static PlayerSessionView ensureSessionOwnership(PlayerSessionClient client, String nodeId, UUID playerId) {
        final PlayerSessionView session;
        try {
            session = client.query(playerId);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw new IllegalStateException("player-session query failed for " + playerId + ": "
                        + failure.getStatus().getCode(), failure);
            }
            return claimOrAcquire(client, nodeId, playerId);
        }
        if (session.state() != PlayerSessionView.State.ACTIVE) {
            throw new IllegalStateException("player session for " + playerId + " is " + session.state()
                    + "; replication join requires ACTIVE");
        }
        if (!session.transferId().isEmpty() || !session.sourceNodeId().isEmpty()
                || !session.targetNodeId().isEmpty() || session.transferSent()) {
            throw new IllegalStateException("player session for " + playerId
                    + " carries migration transfer state; replication join is fail-closed");
        }
        if (session.ownerNodeId().equals(nodeId)) {
            LOGGER.info("LOOM_PLAYER_DATA_SESSION_OWNED player={} epoch={} node={}", playerId,
                    session.sessionEpoch(), nodeId);
            return session;
        }
        final PlayerDataRecordView record;
        try {
            record = client.queryPlayerData(playerId).record();
        } catch (StatusRuntimeException failure) {
            throw new IllegalStateException("player-session takeover for " + playerId
                    + " requires a player-data record with a Region; lookup failed: "
                    + failure.getStatus().getCode(), failure);
        }
        if (!record.hasRegion()) {
            throw new IllegalStateException("player-session takeover for " + playerId
                    + " requires a recorded player Region");
        }
        LOGGER.info("LOOM_PLAYER_DATA_TAKEOVER_START player={} previousOwner={} previousEpoch={} region={},{},{}",
                playerId, session.ownerNodeId(), session.sessionEpoch(), record.regionWorld(),
                record.regionX(), record.regionZ());
        final PlayerSessionView taken;
        try {
            taken = client.takeover(playerId, session.sessionEpoch(), record.regionWorld(),
                    record.regionX(), record.regionZ());
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_TAKEOVER_FAILED player={} previousOwner={} previousEpoch={} region={},{},{} code={} error={}",
                    playerId, session.ownerNodeId(), session.sessionEpoch(), record.regionWorld(),
                    record.regionX(), record.regionZ(), failure.getStatus().getCode(), failure.getMessage(),
                    failure);
            throw new IllegalStateException("player-session takeover failed for " + playerId + ": "
                    + failure.getStatus().getCode(), failure);
        }
        LOGGER.info("LOOM_PLAYER_DATA_TAKEOVER player={} owner={} epoch={} region={},{},{}", playerId,
                taken.ownerNodeId(), taken.sessionEpoch(), record.regionWorld(), record.regionX(),
                record.regionZ());
        return taken;
    }

    /**
     * A missing session record is either a brand-new player (no player-data record, so
     * Acquire) or a split authority (player-data record exists, so Claim with its recorded
     * Region and authority-verified placement/lease; Acquire fails closed for that state).
     */
    private static PlayerSessionView claimOrAcquire(PlayerSessionClient client, String nodeId, UUID playerId) {
        final PlayerDataQueryView query;
        try {
            query = client.queryPlayerData(playerId);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw new IllegalStateException("player-session record is missing and player-data lookup failed for "
                        + playerId + ": " + failure.getStatus().getCode(), failure);
            }
            PlayerSessionView acquired = client.acquire(playerId);
            LOGGER.info("LOOM_PLAYER_DATA_SESSION_ACQUIRED player={} epoch={} node={}", playerId,
                    acquired.sessionEpoch(), nodeId);
            return acquired;
        }
        if (query.hasSession()) {
            throw new IllegalStateException("player-session record was missing from Query but QueryPlayerData reports "
                    + query.sessionState() + " owner=" + query.currentOwnerNodeId() + " epoch="
                    + query.currentSessionEpoch() + "; retry login");
        }
        final PlayerDataRecordView record = query.record();
        if (!record.hasRegion()) {
            throw new IllegalStateException("player-session record is missing and player-data record v"
                    + record.version() + " has no recorded Region; Claim is unavailable");
        }
        LOGGER.info("LOOM_PLAYER_DATA_CLAIM_START player={} version={} region={},{},{}", playerId,
                record.version(), record.regionWorld(), record.regionX(), record.regionZ());
        final PlayerSessionView claimed;
        try {
            claimed = client.claim(playerId, record.regionWorld(), record.regionX(), record.regionZ());
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_CLAIM_FAILED player={} version={} region={},{},{} code={} error={}",
                    playerId, record.version(), record.regionWorld(), record.regionX(), record.regionZ(),
                    failure.getStatus().getCode(), failure.getMessage(), failure);
            throw new IllegalStateException("player-session claim failed for " + playerId + ": "
                    + failure.getStatus().getCode(), failure);
        }
        LOGGER.info("LOOM_PLAYER_DATA_CLAIMED player={} owner={} epoch={} region={},{},{}", playerId,
                claimed.ownerNodeId(), claimed.sessionEpoch(), record.regionWorld(), record.regionX(),
                record.regionZ());
        return claimed;
    }

    private void recordOwnership(UUID playerId, long sessionEpoch, long knownVersion) {
        playerStates.computeIfAbsent(playerId, ignored -> new PlayerReplicationState())
                .owned(sessionEpoch, knownVersion);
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

    /** Publish failure semantics: only a CAS conflict may refresh and retry once. */
    enum PublishFailure {
        VERSION_CONFLICT,
        FENCED,
        FAILED
    }

    static PublishFailure classifyPublishFailure(StatusRuntimeException failure) {
        Status.Code code = failure.getStatus().getCode();
        if (code == Status.Code.ABORTED) {
            return PublishFailure.VERSION_CONFLICT;
        }
        if (code == Status.Code.FAILED_PRECONDITION || code == Status.Code.PERMISSION_DENIED) {
            return PublishFailure.FENCED;
        }
        return PublishFailure.FAILED;
    }

    private static final class PlayerReplicationState {
        private volatile long sessionEpoch;
        private volatile long knownVersion;
        private volatile boolean fenced;

        long sessionEpoch() {
            return sessionEpoch;
        }

        long knownVersion() {
            return knownVersion;
        }

        boolean fenced() {
            return fenced;
        }

        void owned(long sessionEpoch, long knownVersion) {
            this.sessionEpoch = sessionEpoch;
            this.knownVersion = knownVersion;
            this.fenced = false;
        }

        void remember(long sessionEpoch, long knownVersion) {
            this.sessionEpoch = sessionEpoch;
            this.knownVersion = knownVersion;
        }

        void published(long sessionEpoch, long version) {
            this.sessionEpoch = sessionEpoch;
            this.knownVersion = version;
            this.fenced = false;
        }

        void fence() {
            this.fenced = true;
        }
    }

    enum MarkerState {
        ABSENT,
        VALID,
        INVALID
    }

    record AppliedVersion(long version, String checksum, String sourceNodeId) { }

    record MarkerCheck(MarkerState state, AppliedVersion applied, String reason) { }

    record RestoreOutcome(long appliedVersion, long appliedSize, String sourceNodeId, String checksum,
                          boolean filesRestored, String fallback) { }

    record LocalBackup(Path directory, boolean playerData, boolean playerDataOld, boolean stats,
                       boolean advancements, Map<String, String> hashes) { }

    static int sanitizeBackupRetention(int requested) {
        return Math.max(1, Math.min(MAX_BACKUP_RETENTION, requested));
    }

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

    static Path markerPath(Path playerDataFile, UUID playerId) {
        return playerDataFile.getParent().resolve(".loom-player-replication").resolve(playerId + ".properties");
    }

    static Path backupDirectory(Path playerDataFile) {
        return playerDataFile.getParent().resolve(".loom-player-backups");
    }

    static Path quarantineDirectory(Path playerDataFile) {
        return playerDataFile.getParent().resolve(".loom-player-quarantine");
    }

    /**
     * Reads the local marker and validates it against the actual three local files. A marker is
     * only valid when its version/checksum/source fields are well formed and the local files still
     * encode to its checksum. Missing/truncated/changed data, stats or advancements therefore never
     * become a silent applied-version skip.
     */
    static MarkerCheck inspectMarker(Path playerDataFile, Path statsFile, Path advancementsFile, UUID playerId) {
        Path marker = markerPath(playerDataFile, playerId);
        if (!Files.isRegularFile(marker)) {
            return new MarkerCheck(MarkerState.ABSENT, null, "marker_missing");
        }
        final Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(marker, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException | RuntimeException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_INVALID player={} reason=read_failed error={}", playerId,
                    failure.toString(), failure);
            return new MarkerCheck(MarkerState.INVALID, null, "read_failed");
        }
        final long version;
        try {
            version = Long.parseLong(properties.getProperty("version", "0"));
        } catch (NumberFormatException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_INVALID player={} reason=version_invalid value={}", playerId,
                    properties.getProperty("version"));
            return new MarkerCheck(MarkerState.INVALID, null, "version_invalid");
        }
        final String checksum = properties.getProperty("checksum", "");
        final String sourceNodeId = properties.getProperty("sourceNodeId", "");
        if (version <= 0 || !MARKER_CHECKSUM_PATTERN.matcher(checksum).matches() || sourceNodeId.isEmpty()) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_INVALID player={} reason=fields_invalid version={} checksum={} source={}",
                    playerId, version, checksum, sourceNodeId);
            return new MarkerCheck(MarkerState.INVALID, null, "fields_invalid");
        }
        final Boolean expectedStats = parseOptionalBoolean(properties.getProperty("statsPresent"));
        final Boolean expectedAdvancements = parseOptionalBoolean(properties.getProperty("advancementsPresent"));
        if (expectedStats != null && Files.isRegularFile(statsFile, LinkOption.NOFOLLOW_LINKS) != expectedStats) {
            String reason = expectedStats ? "stats_missing" : "stats_unexpected";
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason={} expectedVersion={} expectedChecksum={} expectedSource={}",
                    playerId, reason, version, checksum, sourceNodeId);
            return new MarkerCheck(MarkerState.INVALID, null, reason);
        }
        if (expectedAdvancements != null
                && Files.isRegularFile(advancementsFile, LinkOption.NOFOLLOW_LINKS) != expectedAdvancements) {
            String reason = expectedAdvancements ? "advancements_missing" : "advancements_unexpected";
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason={} expectedVersion={} expectedChecksum={} expectedSource={}",
                    playerId, reason, version, checksum, sourceNodeId);
            return new MarkerCheck(MarkerState.INVALID, null, reason);
        }
        if (!Files.isRegularFile(playerDataFile, LinkOption.NOFOLLOW_LINKS)) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason=player_data_missing expectedVersion={} expectedChecksum={} expectedSource={} statsPresent={} advancementsPresent={}",
                    playerId, version, checksum, sourceNodeId, expectedStats, expectedAdvancements);
            return new MarkerCheck(MarkerState.INVALID, null, "player_data_missing");
        }
        final String actualChecksum;
        try {
            LoomPlayerSnapshot local = LoomPlayerSnapshot.captureFromFiles(playerId, playerDataFile, statsFile,
                    advancementsFile);
            actualChecksum = sha256Hex(local.encode());
        } catch (IOException | RuntimeException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason=local_files_unreadable expectedVersion={} expectedChecksum={} expectedSource={} dataPresent={} statsPresent={} advancementsPresent={} error={}",
                    playerId, version, checksum, sourceNodeId, true,
                    Files.isRegularFile(statsFile, LinkOption.NOFOLLOW_LINKS),
                    Files.isRegularFile(advancementsFile, LinkOption.NOFOLLOW_LINKS), failure.toString(), failure);
            return new MarkerCheck(MarkerState.INVALID, null, "local_files_unreadable");
        }
        if (!checksum.equals(actualChecksum)) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_MISMATCH player={} reason=checksum_mismatch expectedVersion={} expectedChecksum={} expectedSource={} actualChecksum={} dataPresent={} statsPresent={} advancementsPresent={}",
                    playerId, version, checksum, sourceNodeId, actualChecksum,
                    Files.isRegularFile(playerDataFile, LinkOption.NOFOLLOW_LINKS),
                    Files.isRegularFile(statsFile, LinkOption.NOFOLLOW_LINKS),
                    Files.isRegularFile(advancementsFile, LinkOption.NOFOLLOW_LINKS));
            return new MarkerCheck(MarkerState.INVALID, null, "checksum_mismatch");
        }
        return new MarkerCheck(MarkerState.VALID,
                new AppliedVersion(version, checksum, sourceNodeId), "ok");
    }

    /**
     * True only when a validated local marker covers the remote record: local is strictly newer,
     * or the same version with the same checksum and source. Same-version metadata differences
     * are reported as a marker mismatch and force a restore instead of silently skipping.
     */
    static boolean localMarkerCoversRemote(MarkerCheck marker, PlayerDataView remote) {
        if (marker.state() != MarkerState.VALID) {
            return false;
        }
        AppliedVersion applied = marker.applied();
        if (applied.version() > remote.version()) {
            return true;
        }
        return applied.version() == remote.version()
                && applied.checksum().equals(remote.snapshotChecksum())
                && applied.sourceNodeId().equals(remote.sourceNodeId());
    }

    static void writeMarker(Path playerDataFile, UUID playerId, long version, String checksum,
                            String sourceNodeId, boolean statsPresent, boolean advancementsPresent) throws IOException {
        Path marker = markerPath(playerDataFile, playerId);
        Properties properties = new Properties();
        properties.setProperty("version", Long.toString(version));
        properties.setProperty("checksum", checksum);
        properties.setProperty("sourceNodeId", sourceNodeId);
        properties.setProperty("statsPresent", Boolean.toString(statsPresent));
        properties.setProperty("advancementsPresent", Boolean.toString(advancementsPresent));
        writePropertiesAtomically(marker, properties);
    }

    static LocalBackup backupLocalFiles(Path dataFile, Path statsFile, Path advancementsFile,
                                        UUID playerId, long remoteVersion, int retention) throws IOException {
        Path oldFile = playerDataOldFile(dataFile);
        boolean playerData = Files.isRegularFile(dataFile, LinkOption.NOFOLLOW_LINKS);
        boolean playerDataOld = Files.isRegularFile(oldFile, LinkOption.NOFOLLOW_LINKS);
        boolean stats = Files.isRegularFile(statsFile, LinkOption.NOFOLLOW_LINKS);
        boolean advancements = Files.isRegularFile(advancementsFile, LinkOption.NOFOLLOW_LINKS);
        if (!playerData && !playerDataOld && !stats && !advancements) {
            return new LocalBackup(null, false, false, false, false, Map.of());
        }
        Path backups = backupDirectory(dataFile);
        Files.createDirectories(backups);
        Path directory = backups.resolve(playerId + "-v" + remoteVersion + "-" + System.currentTimeMillis()
                + "-" + RESOURCE_SEQUENCE.incrementAndGet());
        Map<String, String> hashes = new HashMap<>();
        boolean success = false;
        Files.createDirectories(directory);
        try {
            if (playerData) {
                hashes.put("data", copyFileAtomically(dataFile, directory.resolve(dataFile.getFileName())));
            }
            if (playerDataOld) {
                hashes.put("old", copyFileAtomically(oldFile, directory.resolve(oldFile.getFileName())));
            }
            if (stats) {
                hashes.put("stats", copyFileAtomically(statsFile, directory.resolve("stats.json")));
            }
            if (advancements) {
                hashes.put("advancements", copyFileAtomically(advancementsFile, directory.resolve("advancements.json")));
            }
            pruneBackups(backups, playerId, sanitizeBackupRetention(retention), directory);
            success = true;
            return new LocalBackup(directory, playerData, playerDataOld, stats, advancements, Map.copyOf(hashes));
        } finally {
            if (!success) {
                deleteRecursively(directory);
            }
        }
    }

    static void restoreLocalBackup(LocalBackup backup, Path dataFile, Path statsFile,
                                   Path advancementsFile) throws IOException {
        Path oldFile = playerDataOldFile(dataFile);
        restoreBackupFile(backup, "data", backup.directory() == null ? null : backup.directory().resolve(dataFile.getFileName()), dataFile);
        restoreBackupFile(backup, "old", backup.directory() == null ? null : backup.directory().resolve(oldFile.getFileName()), oldFile);
        restoreBackupFile(backup, "stats", backup.directory() == null ? null : backup.directory().resolve("stats.json"), statsFile);
        restoreBackupFile(backup, "advancements", backup.directory() == null ? null : backup.directory().resolve("advancements.json"), advancementsFile);
    }

    private static void restoreBackupFile(LocalBackup backup, String key, Path backupFile, Path target) throws IOException {
        final String expectedHash = backup.hashes().get(key);
        if (expectedHash == null) {
            Files.deleteIfExists(target);
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("could not remove backup-absent target " + target);
            }
            return;
        }
        if (backupFile == null || !Files.isRegularFile(backupFile, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("backup file is missing for " + key + ": " + backupFile);
        }
        byte[] data = Files.readAllBytes(backupFile);
        if (!expectedHash.equals(sha256Hex(data))) {
            throw new IOException("backup file checksum mismatch: " + backupFile);
        }
        writeBytesAtomically(target, data);
        if (!sameContent(target, data)) {
            throw new IOException("restored backup does not match after write: " + target);
        }
    }

    static Path quarantineSnapshot(Path playerDataFile, UUID playerId, PlayerDataView remote, String reason,
                                   int retention) {
        Path directory = quarantineDirectory(playerDataFile);
        String name = playerId + "-v" + remote.version() + "-" + System.currentTimeMillis() + "-"
                + RESOURCE_SEQUENCE.incrementAndGet();
        Path snapshotPath = directory.resolve(name + ".snapshot");
        Path metadataPath = directory.resolve(name + ".properties");
        try {
            Files.createDirectories(directory);
            writeBytesAtomically(snapshotPath, remote.snapshot());
            Properties metadata = new Properties();
            metadata.setProperty("version", Long.toString(remote.version()));
            metadata.setProperty("sourceNodeId", remote.sourceNodeId());
            metadata.setProperty("ownerNodeId", remote.ownerNodeId());
            metadata.setProperty("sessionEpoch", Long.toString(remote.sessionEpoch()));
            metadata.setProperty("checksum", remote.snapshotChecksum());
            metadata.setProperty("size", Long.toString(remote.snapshotSize()));
            metadata.setProperty("reason", reason);
            metadata.setProperty("recordedAt", Long.toString(System.currentTimeMillis()));
            writePropertiesAtomically(metadataPath, metadata);
            pruneQuarantine(directory, playerId, sanitizeBackupRetention(retention));
            LOGGER.warn("LOOM_PLAYER_DATA_SNAPSHOT_QUARANTINED player={} version={} source={} checksum={} reason={} path={}",
                    playerId, remote.version(), remote.sourceNodeId(), remote.snapshotChecksum(), reason,
                    snapshotPath);
            return snapshotPath;
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_PLAYER_DATA_QUARANTINE_FAILED player={} version={} reason={} error={}",
                    playerId, remote.version(), reason, failure.toString(), failure);
            return null;
        }
    }

    /**
     * Restores the remote snapshot, or quarantines it and falls back to the authority previous
     * version, preserved local files or a fresh start when configured. The caller remains
     * responsible for updating player generation and ownership state. Backup directories are only
     * created when a file restore is actually attempted (never for an unreadable snapshot), and
     * are written atomically with retention pruning.
     */
    static RestoreOutcome restoreRemoteSnapshot(UUID playerId, PlayerSessionClient client, Path dataFile,
                                                Path statsFile, Path advancementsFile, PlayerDataView remote,
                                                long sessionEpoch, boolean fallbackEnabled, int backupRetention)
            throws IOException {
        final int retention = sanitizeBackupRetention(backupRetention);
        final LoomPlayerSnapshot snapshot;
        try {
            snapshot = LoomPlayerSnapshot.decode(remote.snapshot(), playerId);
        } catch (IOException | RuntimeException decodeFailure) {
            LOGGER.warn("LOOM_PLAYER_DATA_SNAPSHOT_BAD player={} version={} source={} reason=decode_failed error={}",
                    playerId, remote.version(), remote.sourceNodeId(), decodeFailure.toString(), decodeFailure);
            quarantineSnapshot(dataFile, playerId, remote, "decode_failed", retention);
            return restoreFallback(playerId, client, dataFile, statsFile, advancementsFile, remote,
                    sessionEpoch, fallbackEnabled, retention, null, decodeFailure);
        }
        final LocalBackup backup;
        try {
            backup = backupLocalFiles(dataFile, statsFile, advancementsFile, playerId, remote.version(), retention);
        } catch (IOException backupFailure) {
            LOGGER.error("LOOM_PLAYER_DATA_BACKUP_FAILED player={} version={} error={}", playerId,
                    remote.version(), backupFailure.toString(), backupFailure);
            if (fallbackEnabled && Files.isRegularFile(dataFile, LinkOption.NOFOLLOW_LINKS)) {
                LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason=local_preserved_backup_failed remoteVersion={}",
                        playerId, remote.version());
                return new RestoreOutcome(remote.version(), remote.snapshotSize(), remote.sourceNodeId(),
                        remote.snapshotChecksum(), false, "local_preserved");
            }
            throw backupFailure;
        }
        try {
            snapshot.restore(dataFile, statsFile, advancementsFile);
        } catch (IOException | RuntimeException restoreFailure) {
            LOGGER.warn("LOOM_PLAYER_DATA_SNAPSHOT_RESTORE_FAILED player={} version={} source={} error={}",
                    playerId, remote.version(), remote.sourceNodeId(), restoreFailure.toString(), restoreFailure);
            boolean rolledBack = rollbackAfterFailure(playerId, backup, dataFile, statsFile, advancementsFile,
                    restoreFailure);
            quarantineSnapshot(dataFile, playerId, remote, "restore_failed", retention);
            if (!rolledBack) {
                if (restoreFailure instanceof IOException ioFailure) {
                    throw ioFailure;
                }
                throw new IOException("failed to restore replicated player data after rollback failure", restoreFailure);
            }
            return restoreFallback(playerId, client, dataFile, statsFile, advancementsFile, remote,
                    sessionEpoch, fallbackEnabled, retention, backup, restoreFailure);
        }
        try {
            writeMarker(dataFile, playerId, remote.version(), remote.snapshotChecksum(), remote.sourceNodeId(),
                    snapshot.stats() != null, snapshot.advancements() != null);
        } catch (IOException markerFailure) {
            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_WRITE_FAILED player={} version={} error={}", playerId,
                    remote.version(), markerFailure.toString(), markerFailure);
        }
        LOGGER.info("LOOM_PLAYER_DATA_RESTORE_APPLIED player={} version={} source={} size={} checksum={}",
                playerId, remote.version(), remote.sourceNodeId(), remote.snapshotSize(),
                remote.snapshotChecksum());
        return new RestoreOutcome(remote.version(), remote.snapshotSize(), remote.sourceNodeId(),
                remote.snapshotChecksum(), true, null);
    }

    private static RestoreOutcome restoreFallback(UUID playerId, PlayerSessionClient client, Path dataFile,
                                                  Path statsFile, Path advancementsFile, PlayerDataView remote,
                                                  long sessionEpoch, boolean fallbackEnabled, int retention,
                                                  LocalBackup existingBackup, Throwable primaryFailure)
            throws IOException {
        if (!fallbackEnabled) {
            if (primaryFailure instanceof IOException ioFailure) {
                throw ioFailure;
            }
            throw new IOException("failed to restore replicated player data with fallback disabled", primaryFailure);
        }
        if (remote.version() > 1L) {
            final PlayerDataView previous;
            try {
                previous = client.getPreviousPlayerData(playerId, sessionEpoch);
            } catch (StatusRuntimeException previousFailure) {
                LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_PREVIOUS_UNAVAILABLE player={} version={} code={} error={}",
                        playerId, remote.version(), previousFailure.getStatus().getCode(),
                        previousFailure.getMessage(), previousFailure);
                return finishFallback(playerId, dataFile, remote);
            } catch (RuntimeException previousFailure) {
                LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_PREVIOUS_UNAVAILABLE player={} version={} error={}",
                        playerId, remote.version(), previousFailure.toString(), previousFailure);
                return finishFallback(playerId, dataFile, remote);
            }
            if (previous != null && previous.version() < remote.version()) {
                LocalBackup backup = existingBackup;
                if (backup == null) {
                    try {
                        backup = backupLocalFiles(dataFile, statsFile, advancementsFile, playerId,
                                previous.version(), retention);
                    } catch (IOException backupFailure) {
                        LOGGER.error("LOOM_PLAYER_DATA_BACKUP_FAILED player={} version={} error={}",
                                playerId, previous.version(), backupFailure.toString(), backupFailure);
                        backup = null;
                    }
                }
                if (backup != null) {
                    try {
                        LoomPlayerSnapshot previousSnapshot = LoomPlayerSnapshot.decode(previous.snapshot(), playerId);
                        previousSnapshot.restore(dataFile, statsFile, advancementsFile);
                        try {
                            writeMarker(dataFile, playerId, previous.version(), previous.snapshotChecksum(),
                                    previous.sourceNodeId(), previousSnapshot.stats() != null,
                                    previousSnapshot.advancements() != null);
                        } catch (IOException markerFailure) {
                            LOGGER.warn("LOOM_PLAYER_DATA_MARKER_WRITE_FAILED player={} version={} error={}",
                                    playerId, previous.version(), markerFailure.toString(), markerFailure);
                        }
                        LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason=previous_version badVersion={} appliedVersion={} source={} checksum={}",
                                playerId, remote.version(), previous.version(), previous.sourceNodeId(),
                                previous.snapshotChecksum());
                        return new RestoreOutcome(previous.version(), previous.snapshotSize(),
                                previous.sourceNodeId(), previous.snapshotChecksum(), true,
                                "previous_version");
                    } catch (IOException | RuntimeException previousRestoreFailure) {
                        LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_PREVIOUS_FAILED player={} version={} error={}",
                                playerId, previous.version(), previousRestoreFailure.toString(),
                                previousRestoreFailure);
                        if (!rollbackAfterFailure(playerId, backup, dataFile, statsFile, advancementsFile,
                                previousRestoreFailure)) {
                            throw new IOException("failed to roll back local player data after previous-version restore failure",
                                    previousRestoreFailure);
                        }
                    }
                }
            }
        }
        return finishFallback(playerId, dataFile, remote);
    }

    private static RestoreOutcome finishFallback(UUID playerId, Path dataFile, PlayerDataView remote) {
        if (Files.isRegularFile(dataFile, LinkOption.NOFOLLOW_LINKS)) {
            LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason=local_preserved badVersion={} remoteSource={} remoteChecksum={}",
                    playerId, remote.version(), remote.sourceNodeId(), remote.snapshotChecksum());
            return new RestoreOutcome(remote.version(), remote.snapshotSize(), remote.sourceNodeId(),
                    remote.snapshotChecksum(), false, "local_preserved");
        }
        LOGGER.warn("LOOM_PLAYER_DATA_RESTORE_FALLBACK player={} reason=fresh_start badVersion={} remoteSource={} remoteChecksum={}",
                playerId, remote.version(), remote.sourceNodeId(), remote.snapshotChecksum());
        return new RestoreOutcome(remote.version(), remote.snapshotSize(), remote.sourceNodeId(),
                remote.snapshotChecksum(), false, "fresh_start");
    }

    private static boolean rollbackAfterFailure(UUID playerId, LocalBackup backup, Path dataFile,
                                                Path statsFile, Path advancementsFile, Throwable failure) {
        try {
            restoreLocalBackup(backup, dataFile, statsFile, advancementsFile);
            return true;
        } catch (IOException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
            LOGGER.error("LOOM_PLAYER_DATA_RESTORE_ROLLBACK_FAILED player={} backup={} error={}",
                    playerId, backup.directory(), rollbackFailure.toString(), rollbackFailure);
            return false;
        }
    }

    private static void pruneBackups(Path backupsDirectory, UUID playerId, int retention, Path currentDirectory) {
        String prefix = playerId + "-v";
        final List<Path> entries = new ArrayList<>();
        try (Stream<Path> stream = Files.list(backupsDirectory)) {
            stream.filter(Files::isDirectory)
                    .filter(path -> path.getFileName().toString().startsWith(prefix))
                    .forEach(entries::add);
        } catch (IOException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_BACKUP_PRUNE_FAILED player={} error={}", playerId,
                    failure.toString(), failure);
            return;
        }
        entries.sort(Comparator.comparingLong((Path path) -> lastModifiedMillis(path))
                .thenComparing(path -> path.getFileName().toString()));
        final int remove = Math.max(0, entries.size() - retention);
        int removed = 0;
        for (Path entry : entries) {
            if (removed >= remove) {
                break;
            }
            if (entry.equals(currentDirectory)) {
                continue;
            }
            deleteRecursively(entry);
            removed++;
        }
        if (removed > 0) {
            LOGGER.info("LOOM_PLAYER_DATA_BACKUP_PRUNED player={} retained={} removed={}", playerId,
                    entries.size() - removed, removed);
        }
    }

    private static void pruneQuarantine(Path quarantineDirectory, UUID playerId, int retention) {
        String prefix = playerId + "-v";
        final List<Path> snapshots = new ArrayList<>();
        try (Stream<Path> stream = Files.list(quarantineDirectory)) {
            stream.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith(prefix))
                    .filter(path -> path.getFileName().toString().endsWith(".snapshot"))
                    .forEach(snapshots::add);
        } catch (IOException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_QUARANTINE_PRUNE_FAILED player={} error={}", playerId,
                    failure.toString(), failure);
            return;
        }
        snapshots.sort(Comparator.comparingLong((Path path) -> lastModifiedMillis(path))
                .thenComparing(path -> path.getFileName().toString()));
        int remove = Math.max(0, snapshots.size() - sanitizeBackupRetention(retention));
        for (int index = 0; index < remove; index++) {
            Path snapshot = snapshots.get(index);
            String name = snapshot.getFileName().toString();
            String base = name.substring(0, name.length() - ".snapshot".length());
            deleteRecursively(snapshot);
            deleteRecursively(quarantineDirectory.resolve(base + ".properties"));
        }
        if (remove > 0) {
            LOGGER.info("LOOM_PLAYER_DATA_QUARANTINE_PRUNED player={} retained={} removed={}", playerId,
                    snapshots.size() - remove, remove);
        }
    }

    private static long lastModifiedMillis(Path path) {
        try {
            return Files.getLastModifiedTime(path).toMillis();
        } catch (IOException failure) {
            return 0L;
        }
    }

    private static void deleteRecursively(Path path) {
        if (path == null || !Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(entry -> {
                try {
                    Files.deleteIfExists(entry);
                } catch (IOException failure) {
                    LOGGER.warn("LOOM_PLAYER_DATA_CLEANUP_FAILED path={} error={}", entry, failure.toString(), failure);
                }
            });
        } catch (IOException failure) {
            LOGGER.warn("LOOM_PLAYER_DATA_CLEANUP_FAILED path={} error={}", path, failure.toString(), failure);
        }
    }

    private static Boolean parseOptionalBoolean(String value) {
        if (value == null) {
            return null;
        }
        if ("true".equalsIgnoreCase(value)) {
            return Boolean.TRUE;
        }
        if ("false".equalsIgnoreCase(value)) {
            return Boolean.FALSE;
        }
        return null;
    }

    private static String copyFileAtomically(Path source, Path target) throws IOException {
        byte[] data = Files.readAllBytes(source);
        writeBytesAtomically(target, data);
        if (!sameContent(target, data)) {
            throw new IOException("backup copy does not match after write: " + target);
        }
        return sha256Hex(data);
    }

    private static void writePropertiesAtomically(Path target, Properties properties) throws IOException {
        StringWriter writer = new StringWriter();
        properties.store(writer, "Loom player data replication state");
        writeBytesAtomically(target, writer.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBytesAtomically(Path target, byte[] data) throws IOException {
        Path absolute = target.toAbsolutePath().normalize();
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("file has no parent directory: " + absolute);
        }
        Files.createDirectories(parent);
        Path temporary = Files.createTempFile(parent, "." + absolute.getFileName() + "-", ".tmp");
        boolean moved = false;
        try {
            try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(data);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            try {
                Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException exception) {
                Files.move(temporary, absolute, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;
        } finally {
            if (!moved) {
                Files.deleteIfExists(temporary);
            }
        }
    }

    private static boolean sameContent(Path file, byte[] data) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }
        return Files.size(file) == data.length && java.util.Arrays.equals(Files.readAllBytes(file), data);
    }

    static String sha256Hex(byte[] bytes) {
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
