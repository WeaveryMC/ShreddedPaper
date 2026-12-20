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
    private final ConcurrentHashMap<UUID, PlayerReplicationState> playerStates = new ConcurrentHashMap<>();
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
                runtime.publishSnapshot(playerId, playerDataFile, encoded, checksum,
                        regionWorld, regionX, regionZ, generation, currentState);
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
            recordPublished(playerId, playerDataFile, encoded, checksum, published, state, false);
        } catch (StatusRuntimeException failure) {
            Status.Code code = failure.getStatus().getCode();
            PublishFailure decision = classifyPublishFailure(failure);
            if (decision == PublishFailure.VERSION_CONFLICT) {
                handleVersionConflict(playerId, playerDataFile, encoded, checksum, regionWorld, regionX, regionZ,
                        generation, state, expectedVersion);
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
            recordPublished(playerId, playerDataFile, encoded, checksum, published, state, true);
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
                                 PlayerDataView published, PlayerReplicationState state, boolean retry) {
        try {
            writeMarker(playerDataFile, playerId, published.version(), published.snapshotChecksum(),
                    published.sourceNodeId());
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
                }
                final Path dataFile = playerDataFile(server, playerId);
                final Path statsFile = statsFile(server, playerId);
                final Path advancementsFile = advancementsFile(server, playerId);
                final AppliedVersion applied = readAppliedVersion(dataFile, playerId);
                if (applied != null && applied.version() >= remote.version() && Files.isRegularFile(dataFile)) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=applied_version appliedVersion={} remoteVersion={} sessionEpoch={}",
                            playerId, applied.version(), remote.version(), sessionEpoch);
                    runtime.recordOwnership(playerId, sessionEpoch, remote.version());
                    return;
                }
                if (remote.sourceNodeId().equals(runtime.nodeId) && Files.isRegularFile(dataFile)) {
                    LOGGER.info("LOOM_PLAYER_DATA_RESTORE_SKIPPED player={} reason=local_source version={} sessionEpoch={}",
                            playerId, remote.version(), sessionEpoch);
                    runtime.recordOwnership(playerId, sessionEpoch, remote.version());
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
                runtime.recordOwnership(playerId, sessionEpoch, remote.version());
                LOGGER.info("LOOM_PLAYER_DATA_RESTORED player={} version={} source={} size={} checksum={} sessionEpoch={}",
                        playerId, remote.version(), remote.sourceNodeId(), remote.snapshotSize(),
                        remote.snapshotChecksum(), sessionEpoch);
            } finally {
                lock.unlock();
            }
        });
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
