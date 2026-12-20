package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.ShreddedPaper;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import io.multipaper.shreddedpaper.threading.ShreddedPaperRegionScheduler;
import mc.weavery.loom.region.PlayerSessionClient;
import mc.weavery.loom.region.PlayerSessionView;
import mc.weavery.loom.region.PrepareJoinResult;
import mc.weavery.loom.region.RegionId;
import net.minecraft.core.BlockPos;
import net.minecraft.network.Connection;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.common.ClientboundTransferPacket;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.level.storage.LevelResource;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Blocking session RPC and file work is confined to the session executor, never a Region thread. */
public final class LoomPlayerSession implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final int EXPERIMENT_REGION_A = 100;
    private static final int EXPERIMENT_REGION_B = 104;
    private static final int EXPERIMENT_REGION_Z = 100;
    private static final ConcurrentMap<UUID, Destination> DESTINATIONS = new ConcurrentHashMap<>();
    private static final ConcurrentMap<UUID, JoinAdmission> JOINS = new ConcurrentHashMap<>();
    private static volatile LoomPlayerSession instance;

    private final String nodeId;
    private final Rpc rpc;
    private final ExecutorService executor;
    private final ConcurrentMap<UUID, CompletableFuture<Void>> tails = new ConcurrentHashMap<>();
    private boolean closed;

    private LoomPlayerSession(String nodeId, Rpc rpc, ExecutorService executor) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /** Validates the experiment before the first save or player connection. */
    public static void start(ShreddedPaperConfiguration.Loom config) {
        Objects.requireNonNull(config, "config");
        if (!config.playerMigrationEnabled) {
            return;
        }
        if (!config.enabled) {
            throw new IllegalStateException("loom.player-migration-enabled requires loom.enabled=true");
        }
        ShreddedPaperConfiguration configuration = ShreddedPaperConfiguration.get();
        if (configuration == null || configuration.optimizations == null) {
            throw new IllegalStateException("ShreddedPaper configuration is not loaded");
        }
        LoomPlayerSnapshot.requireSynchronousPlayerSaves(configuration.optimizations.writePlayerSavesAsync);
        synchronized (LoomPlayerSession.class) {
            if (instance != null) {
                throw new IllegalStateException("Loom player-session runtime is already initialized");
            }
            PlayerSessionClient client = new PlayerSessionClient(config.sidecarAddress, config.nodeId,
                    Duration.ofMillis(config.rpcTimeoutMillis));
            AtomicInteger ids = new AtomicInteger();
            ExecutorService executor = Executors.newFixedThreadPool(2, runnable -> {
                Thread thread = new Thread(runnable, "loom-player-session-io-" + ids.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });
            instance = new LoomPlayerSession(config.nodeId, new ClientRpc(client), executor);
        }
        LOGGER.warn("Experimental player-only migration is enabled for node {} using a loopback sidecar; "
                + "production authentication, automatic failover and shared world-store are not provided", config.nodeId);
    }

    public static boolean enabled() {
        return instance != null;
    }

    /** Acquire, then freeze and capture before Begin can make the authority SEALING. */
    public static CompletableFuture<String> start(MinecraftServer server, String playerName, String targetNode) {
        Objects.requireNonNull(server, "server");
        if (playerName == null || playerName.isBlank() || targetNode == null || targetNode.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("player name and target node are required"));
        }
        LoomPlayerSession session = requireRunning();
        final ServerPlayer player;
        try {
            player = requireOnline(server, playerName);
            requireSourcePosition(player);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        UUID playerId = player.getUUID();
        return session.call(playerId, () -> {
            PlayerSessionView active = session.rpc.acquire(playerId);
            require(active.state() == PlayerSessionView.State.ACTIVE && active.ownerNodeId().equals(session.nodeId),
                    "source player is not ACTIVE on this node");
            String transferId = UUID.randomUUID().toString().replace("-", "");
            Captured captured = captureOnRegionThread(server, player);
            PlayerSessionView sealing = session.rpc.begin(playerId, active.sessionEpoch(), targetNode, transferId);
            require(sealing.state() == PlayerSessionView.State.SEALING, "Begin did not enter SEALING");
            byte[] encoded = captured.snapshot().encode();
            String checksum = checksum(encoded);
            PlayerSessionView sealed = session.rpc.seal(playerId, transferId, active.sessionEpoch(), encoded, checksum);
            require(sealed.state() == PlayerSessionView.State.SEALED
                            && sealed.sessionEpoch() == active.sessionEpoch() + 1,
                    "Seal did not produce the expected sealed epoch");
            LoomPlayerMigration.markSealed(playerId, transferId);
            return sealedRecord(playerId, transferId, sealed.sessionEpoch(), targetNode, checksum);
        });
    }

    /** Restores an explicitly mapped destination before publishing TARGET_READY. */
    public static CompletableFuture<String> prepareTarget(MinecraftServer server, UUID playerId,
                                                           double x, double y, double z, float yaw, float pitch) {
        Objects.requireNonNull(server, "server");
        Objects.requireNonNull(playerId, "playerId");
        LoomPlayerSession session = requireRunning();
        final ServerLevel level;
        final RegionId targetRegion;
        final LoomPlayerDestination.TargetWorld target;
        try {
            level = server.overworld();
            RegionPos center = RegionPos.forBlockPos(BlockPos.containing(x, y, z));
            requireExperimentRegionOwnership(center, "target");
            targetRegion = new RegionId(WorldUtil.getWorldName(level), center.x, center.z);
            target = new LoomPlayerDestination.TargetWorld(level.getWorld().getUID(), level.getWorld().getName(),
                    level.dimension().identifier().toString(), x, y, z, yaw, pitch);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return session.call(playerId, () -> {
            PlayerSessionView metadata = session.rpc.query(playerId);
            require(metadata.playerUuid().equals(playerId), "query returned a different player");
            requireRestorableTarget(metadata, session.nodeId);
            PrepareJoinResult join = session.rpc.prepareJoin(playerId, metadata.transferId(),
                    metadata.sessionEpoch(), metadata.snapshotChecksum(), true);
            require(join.restoreRequired(), "an already ACTIVE target has no prepare-target snapshot");
            Destination previous = DESTINATIONS.get(playerId);
            Destination destination = destinationFor(metadata, join, target, previous);
            destination.mapped().restore(playerDataFile(server, playerId), statsFile(server, playerId),
                    advancementsFile(server, playerId));
            DESTINATIONS.put(playerId, destination);
            // Revalidate the already-owned complete footprint; this never transfers a Region lease.
            requireRegionRuntime().awaitGameplayWritable(targetRegion).join();
            PlayerSessionView ready = session.rpc.targetReady(playerId, metadata.transferId(),
                    metadata.sessionEpoch(), metadata.snapshotChecksum());
            require(sameTransfer(metadata, ready), "TARGET_READY changed the immutable transfer identity");
            return "LOOM_PLAYER_MIGRATION_TARGET_READY player=" + playerId + " transferId="
                    + metadata.transferId() + " epoch=" + metadata.sessionEpoch()
                    + " checksum=" + metadata.snapshotChecksum();
        });
    }

    /** Commits only TARGET_READY, then sends vanilla's transfer packet without a manual kick. */
    public static CompletableFuture<List<String>> commit(MinecraftServer server, UUID playerId,
                                                          String host, int port) {
        Objects.requireNonNull(server, "server");
        Objects.requireNonNull(playerId, "playerId");
        LoomPlayerSession session = requireRunning();
        try {
            requireLoopback(host, port);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return session.call(playerId, () -> {
            PlayerSessionView metadata = session.rpc.query(playerId);
            require(metadata.playerUuid().equals(playerId), "query returned a different player");
            require(metadata.sourceNodeId().equals(session.nodeId)
                            && (metadata.state() == PlayerSessionView.State.TARGET_READY
                            || metadata.state() == PlayerSessionView.State.COMMITTED
                            || metadata.state() == PlayerSessionView.State.ACTIVE),
                    "source commit requires TARGET_READY or an idempotent COMMITTED/ACTIVE retry");
            boolean localSent = LoomPlayerMigration.isTransferSent(playerId);
            if (metadata.state() == PlayerSessionView.State.ACTIVE) {
                require((metadata.transferSent() || localSent) && metadata.ownerNodeId().equals(metadata.targetNodeId())
                                && !metadata.targetNodeId().isEmpty()
                                && !metadata.targetNodeId().equals(session.nodeId)
                                && !metadata.transferId().isEmpty() && metadata.sessionEpoch() > 1
                                && metadata.transferSourceEpoch() == metadata.sessionEpoch() - 1
                                && metadata.snapshotChecksum().matches("[0-9a-f]{64}") && metadata.snapshotSize() > 0,
                        "source ACTIVE retry requires a complete transferred tombstone with transferSent=true or a local TRANSFER_SENT barrier");
            }
            if (!LoomPlayerMigration.isPlayerQuiesced(playerId)) {
                throw new IllegalStateException("source migration barrier is missing; commit is fail-closed");
            }
            ServerPlayer player = server.getPlayerList().getPlayer(playerId);
            if (LoomPlayerMigration.isSealed(playerId)) {
                LoomPlayerMigration.markTargetReady(playerId);
            }
            PlayerSessionView committed = session.rpc.commit(playerId, metadata.transferId(),
                    metadata.sessionEpoch(), metadata.snapshotChecksum());
            require((committed.state() == PlayerSessionView.State.COMMITTED
                            || committed.state() == PlayerSessionView.State.ACTIVE)
                            && sameTransfer(metadata, committed)
                            && (!metadata.transferSent() || committed.transferSent()),
                    "Commit did not commit the target session");
            if (LoomPlayerMigration.isTargetReady(playerId)) {
                LoomPlayerMigration.markCommitted(playerId);
            }
            String committedRecord = "LOOM_PLAYER_MIGRATION_COMMITTED player=" + playerId
                    + " transferId=" + metadata.transferId() + " epoch=" + metadata.sessionEpoch();
            boolean delivered = committed.transferSent() || metadata.transferSent() || localSent;
            if (!committed.transferSent()) {
                if (!localSent) {
                    if (player != null && player.connection.connection.isConnected()) {
                        // Connection.send is thread-safe. Scheduling this on the quiesced player scheduler
                        // would never run. Mark locally immediately after queuing so a failed Mark RPC retry
                        // cannot enqueue a second transfer. The Region remains frozen until durable success.
                        player.connection.send(new ClientboundTransferPacket(host, port));
                        delivered = true;
                    } else {
                        // Source player left before delivery. Mark the authority as sent so the target
                        // can restore the retained snapshot on an ordinary login, then release the
                        // local barrier below so deferred source cleanup can run.
                        LOGGER.warn("LOOM_PLAYER_MIGRATION_TRANSFER_RECOVERY player={} transferId={} epoch={} undelivered=true",
                                playerId, metadata.transferId(), metadata.sessionEpoch());
                    }
                    LoomPlayerMigration.markTransferSent(playerId);
                }
                PlayerSessionView marked = session.rpc.markTransferSent(playerId, metadata.transferId(),
                        metadata.sessionEpoch(), metadata.snapshotChecksum());
                require(marked.transferSent() && sameTransfer(committed, marked),
                        "MarkTransferSent did not durably confirm the committed transfer");
            }
            if (!LoomPlayerMigration.isTransferSent(playerId)) {
                // An authority-side sent marker is sufficient idempotent evidence; never send twice.
                LoomPlayerMigration.markTransferSent(playerId);
            }
            LoomPlayerMigration.resumeSourceTickForTransfer(playerId);
            String sendRecord = delivered
                    ? "LOOM_PLAYER_MIGRATION_TRANSFER_SENT player=" + playerId
                            + " transferId=" + metadata.transferId() + " host=" + host + " port=" + port
                    : "LOOM_PLAYER_MIGRATION_TRANSFER_RECOVERED player=" + playerId
                            + " transferId=" + metadata.transferId() + " epoch=" + metadata.sessionEpoch()
                            + " undelivered=true";
            return List.of(committedRecord, sendRecord);
        });
    }

    /** Starts a pollable join operation. Null means the ordinary non-migration path must run. */
    public static JoinAdmission beginJoin(MinecraftServer server, UUID playerId) {
        return beginJoin(server, playerId, false);
    }

    public static JoinAdmission beginJoin(MinecraftServer server, UUID playerId, boolean transferredIntent) {
        Objects.requireNonNull(playerId, "playerId");
        ShreddedPaperConfiguration configuration = ShreddedPaperConfiguration.get();
        if (configuration == null || configuration.loom == null || !configuration.loom.playerMigrationEnabled) {
            return null;
        }
        final LoomPlayerSession session;
        try {
            session = requireRunning();
        } catch (RuntimeException failure) {
            return new JoinAdmission(playerId, transferredIntent, CompletableFuture.failedFuture(failure));
        }
        synchronized (JOINS) {
            if (JOINS.containsKey(playerId)) {
                return new JoinAdmission(playerId, transferredIntent, CompletableFuture.failedFuture(
                        new IllegalStateException("another join for this player is already in progress")));
            }
            JoinAdmission admission = new JoinAdmission(playerId, transferredIntent, session.call(playerId,
                    () -> session.admitJoin(server, playerId, transferredIntent)));
            JOINS.put(playerId, admission);
            admission.future.whenComplete((ignored, failure) -> {
                if (failure != null) {
                    JOINS.remove(playerId, admission);
                }
            });
            return admission;
        }
    }

    public static void cancelJoin(UUID playerId) {
        JOINS.remove(playerId);
    }

    /**
     * Asynchronous login admission for replicated player data. The restore task first ensures
     * this node owns the player session (Acquire/Takeover) and only then reads/restores player
     * data; migration mode takes precedence in PrepareSpawnTask and is mutually exclusive.
     */
    public static JoinAdmission beginReplicationJoin(MinecraftServer server, UUID playerId) {
        Objects.requireNonNull(server, "server");
        Objects.requireNonNull(playerId, "playerId");
        if (!LoomPlayerDataReplication.enabled()) {
            return null;
        }
        return new JoinAdmission(playerId, false,
                LoomPlayerDataReplication.restoreForLogin(server, playerId)
                        .thenApply(ignored -> new JoinContext(null, false, false)));
    }

    public static void cancelJoin(UUID playerId, JoinAdmission admission) {
        JOINS.remove(playerId, admission);
    }

    /** Runs after placeNewPlayer and all post-placement loads have succeeded. */
    public static void joinComplete(MinecraftServer server, ServerPlayer player, Connection connection) {
        ShreddedPaperConfiguration configuration = ShreddedPaperConfiguration.get();
        if (configuration == null || configuration.loom == null || !configuration.loom.playerMigrationEnabled) {
            return;
        }
        UUID playerId = player.getUUID();
        JoinAdmission admission = JOINS.remove(playerId);
        if (admission == null || admission.poll() != JoinStatus.READY) {
            connection.disconnect(Component.literal("Loom player-session admission is not ready"));
            return;
        }
        JoinContext context = admission.context();
        if (!context.transferred()) {
            return;
        }
        LoomPlayerSession session = requireRunning();
        PlayerSessionView metadata = context.session();
        session.call(playerId, () -> session.rpc.joinComplete(playerId, metadata.transferId(),
                metadata.sessionEpoch(), metadata.snapshotChecksum())).whenComplete((completed, failure) -> {
            String recoveryRecord = recoveryRecord(context, failure);
            if (failure == null) {
                LOGGER.info("LOOM_PLAYER_MIGRATION_ADMITTED player={} transferId={} epoch={} transferred=true",
                        playerId, metadata.transferId(), metadata.sessionEpoch());
                if (recoveryRecord != null) {
                    LOGGER.info(recoveryRecord);
                }
                return;
            }
            LOGGER.error("LOOM_PLAYER_MIGRATION_ADMIT_FAILED player={} transferId={} error={}",
                    playerId, metadata.transferId(), failure.toString(), failure);
            try {
                ShreddedPaper.ensureSync(player, () -> connection.disconnect(Component.literal(
                        "Loom player-session join completion failed; source fallback is disabled")));
            } catch (RuntimeException schedulingFailure) {
                connection.disconnect(Component.literal(
                        "Loom player-session join completion failed; source fallback is disabled"));
                failure.addSuppressed(schedulingFailure);
            }
        });
    }

    private JoinContext admitJoin(MinecraftServer server, UUID playerId, boolean transferredIntent) throws Exception {
        PlayerSessionView metadata;
        try {
            metadata = this.rpc.query(playerId);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw failure;
            }
            if (transferredIntent) {
                throw new IllegalStateException("TRANSFER intent has no player session to resume");
            }
            PlayerSessionView active = this.rpc.acquire(playerId);
            return new JoinContext(active, false, false);
        }
        require(metadata.playerUuid().equals(playerId), "query returned a different player");
        if (metadata.state() == PlayerSessionView.State.ACTIVE && metadata.transferId().isEmpty()) {
            require(!transferredIntent, "TRANSFER intent cannot become a pristine ordinary Acquire");
            require(metadata.ownerNodeId().equals(this.nodeId), "player is ACTIVE on another node");
            return new JoinContext(this.rpc.acquire(playerId), false, false);
        }
        require(metadata.targetNodeId().equals(this.nodeId) && !metadata.sourceNodeId().equals(this.nodeId),
                "transferred player is not assigned to this target; source tombstones are rejected");
        require(!metadata.transferId().isEmpty() && metadata.sessionEpoch() > 1
                        && metadata.transferSourceEpoch() == metadata.sessionEpoch() - 1
                        && metadata.snapshotChecksum().matches("[0-9a-f]{64}"),
                "target transfer metadata is incomplete");
        if (metadata.state() == PlayerSessionView.State.ACTIVE) {
            require(metadata.ownerNodeId().equals(this.nodeId), "transferred player is ACTIVE on another node");
            PrepareJoinResult join = this.rpc.prepareJoin(playerId, metadata.transferId(),
                    metadata.sessionEpoch(), metadata.snapshotChecksum(), transferredIntent);
            require(!join.restoreRequired(), "ACTIVE target unexpectedly requires a restore");
            return new JoinContext(metadata, true, false);
        }
        require(metadata.state() == PlayerSessionView.State.COMMITTED
                        && metadata.ownerNodeId().equals(this.nodeId),
                "target join requires COMMITTED ownership; SEALING/SEALED/TARGET_READY are not admitted");
        require(transferredIntent || metadata.transferSent(),
                "an unsent COMMITTED target requires a real TRANSFER intent; ordinary LOGIN requires transferSent=true");
        PrepareJoinResult join = this.rpc.prepareJoin(playerId, metadata.transferId(),
                metadata.sessionEpoch(), metadata.snapshotChecksum(), transferredIntent);
        Destination destination = DESTINATIONS.get(playerId);
        JoinContext context = recoveryContext(metadata, join, destination, transferredIntent);
        destination.mapped().restore(playerDataFile(server, playerId), statsFile(server, playerId),
                advancementsFile(server, playerId));
        return context;
    }

    /**
     * Replaces a completed transfer's cached destination when a later migration
     * returns to this node; the same transfer must keep its immutable payload.
     */
    static Destination destinationFor(PlayerSessionView metadata, PrepareJoinResult join,
                                     LoomPlayerDestination.TargetWorld target, Destination previous) throws IOException {
        if (previous != null && !sameTransferIdentity(previous.session(), metadata)) {
            previous = null;
        }
        return restoreDestination(metadata, join, target, previous);
    }

    private static boolean sameTransferIdentity(PlayerSessionView left, PlayerSessionView right) {
        return left.playerUuid().equals(right.playerUuid())
                && left.transferId().equals(right.transferId())
                && left.sessionEpoch() == right.sessionEpoch();
    }

    /** Rebuilds restart-lost destination state only from the same immutable authority snapshot. */
    static Destination restoreDestination(PlayerSessionView metadata, PrepareJoinResult join,
                                          LoomPlayerDestination.TargetWorld target, Destination previous) throws IOException {
        LoomPlayerSnapshot source = originalSnapshot(metadata, join);
        if (previous != null) {
            require(previous.target().equals(target) && previous.source().equals(source)
                            && sameTransfer(previous.session(), metadata),
                    "prepare-target cannot change an existing transfer destination or payload");
            return previous;
        }
        return new Destination(metadata, source, LoomPlayerDestination.apply(source, target), target);
    }

    /** Validates the prepared destination before any target file is replaced. */
    static JoinContext recoveryContext(PlayerSessionView metadata, PrepareJoinResult join,
                                       Destination destination, boolean transferredIntent) throws IOException {
        LoomPlayerSnapshot source = originalSnapshot(metadata, join);
        require(destination != null && sameTransfer(destination.session(), metadata)
                        && destination.source().equals(source),
                "prepare-target must retain a matching destination before a transferred join");
        return new JoinContext(metadata, true,
                !transferredIntent && metadata.state() == PlayerSessionView.State.COMMITTED
                        && metadata.transferSent() && join.restoreRequired());
    }

    private static LoomPlayerSnapshot originalSnapshot(PlayerSessionView metadata, PrepareJoinResult join) throws IOException {
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(join, "join");
        require(join.restoreRequired(), "transferred target did not return its original snapshot");
        require(sameTransfer(metadata, join.session()), "PrepareJoin changed the transfer identity");
        byte[] snapshot = join.snapshot();
        require(snapshot.length == metadata.snapshotSize() && checksum(snapshot).equals(metadata.snapshotChecksum()),
                "PrepareJoin snapshot size or checksum does not match the query");
        return LoomPlayerSnapshot.decode(snapshot, metadata.playerUuid());
    }

    static String recoveryRecord(JoinContext context, Throwable failure) {
        if (failure != null || !context.recovery()) {
            return null;
        }
        PlayerSessionView metadata = context.session();
        return "LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED player=" + metadata.playerUuid()
                + " transferId=" + metadata.transferId() + " epoch=" + metadata.sessionEpoch()
                + " checksum=" + metadata.snapshotChecksum() + " resumed=true";
    }

    private static Captured captureOnRegionThread(MinecraftServer server, ServerPlayer player) {
        CompletableFuture<Captured> captured = new CompletableFuture<>();
        RegionPos requestedRegion = RegionPos.forChunk(player.chunkPosition());
        try {
            ShreddedPaperRegionScheduler.schedule(player.level(), requestedRegion, () -> {
                boolean quiesced = false;
                try {
                    if (requireOnline(server, player.getUUID()) != player) {
                        throw new IllegalStateException("source player left before capture");
                    }
                    if (!RegionPos.forChunk(player.chunkPosition()).equals(requestedRegion)) {
                        throw new IllegalStateException("source player changed Region before capture");
                    }
                    RegionId sourceRegion = requireSourcePosition(player);
                    requireSourceCaptureSupported(player);
                    LoomPlayerMigration.quiesce(player.getUUID(), sourceRegion);
                    quiesced = true;
                    LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.capture(player,
                            playerDataFile(server, player.getUUID()), statsFile(server, player.getUUID()),
                            advancementsFile(server, player.getUUID()));
                    captured.complete(new Captured(snapshot));
                } catch (Throwable failure) {
                    // The authority is still ACTIVE before Begin; release a barrier that never
                    // reached Begin so a failed capture cannot freeze the Region forever.
                    if (quiesced) {
                        try {
                            LoomPlayerMigration.releaseSourcePlayer(player.getUUID());
                        } catch (Throwable cleanupFailure) {
                            failure.addSuppressed(cleanupFailure);
                        }
                    }
                    captured.completeExceptionally(failure);
                }
            });
        } catch (Throwable failure) {
            captured.completeExceptionally(failure);
        }
        return captured.join();
    }

    private static void requireSourceCaptureSupported(ServerPlayer player) {
        if (player.getVehicle() != null || !player.getEnderPearls().isEmpty()) {
            throw new IllegalStateException("player migration does not support vehicles or thrown ender pearls");
        }
        if (player.containerMenu != player.inventoryMenu || !player.containerMenu.getCarried().isEmpty()) {
            throw new IllegalStateException("close non-default containers and carried items before player migration");
        }
    }

    private static RegionId requireSourcePosition(ServerPlayer player) {
        RegionPos center = RegionPos.forChunk(player.chunkPosition());
        requireExperimentRegionOwnership(center, "source");
        if (!player.level().getServer().overworld().equals(player.level())) {
            throw new IllegalStateException("the bounded experiment requires an Overworld source Region");
        }
        return new RegionId(WorldUtil.getWorldName(player.level()), center.x, center.z);
    }

    /** Both directions of the bounded 100,100 <-> 104,100 experiment, never an arbitrary Region. */
    static void requireExperimentRegionOwnership(RegionPos center, String role) {
        boolean experiment = center.z == EXPERIMENT_REGION_Z
                && (center.x == EXPERIMENT_REGION_A || center.x == EXPERIMENT_REGION_B);
        if (!experiment) {
            throw new IllegalStateException("the bounded experiment requires " + role
                    + " Region 100,100 or 104,100, got " + center.x + "," + center.z);
        }
        if (!requireRegionRuntime().owns(center)) {
            throw new IllegalStateException(role + " Region " + center.x + "," + center.z
                    + " is not assigned to this node");
        }
    }

    private static ServerPlayer requireOnline(MinecraftServer server, String name) {
        ServerPlayer player = server.getPlayerList().getPlayerByName(name);
        if (player == null) {
            throw new IllegalStateException("source player is not online: " + name);
        }
        return player;
    }

    private static ServerPlayer requireOnline(MinecraftServer server, UUID playerId) {
        ServerPlayer player = server.getPlayerList().getPlayer(playerId);
        if (player == null) {
            throw new IllegalStateException("source player is not online: " + playerId);
        }
        return player;
    }

    private static LoomRegionRuntime requireRegionRuntime() {
        LoomRegionRuntime runtime = LoomRegionRuntime.get();
        if (runtime == null) {
            throw new IllegalStateException("Loom Region runtime is unavailable");
        }
        return runtime;
    }

    private static void requireRestorableTarget(PlayerSessionView metadata, String nodeId) {
        require(metadata.targetNodeId().equals(nodeId) && !metadata.sourceNodeId().equals(nodeId)
                        && (metadata.state() == PlayerSessionView.State.SEALED
                        || metadata.state() == PlayerSessionView.State.TARGET_READY
                        || metadata.state() == PlayerSessionView.State.COMMITTED),
                "query did not return a restorable transfer for this target");
    }

    private static boolean sameTransfer(PlayerSessionView left, PlayerSessionView right) {
        return left.playerUuid().equals(right.playerUuid()) && left.sourceNodeId().equals(right.sourceNodeId())
                && left.targetNodeId().equals(right.targetNodeId()) && left.transferId().equals(right.transferId())
                && left.sessionEpoch() == right.sessionEpoch()
                && left.transferSourceEpoch() == right.transferSourceEpoch()
                && left.snapshotChecksum().equals(right.snapshotChecksum())
                && left.snapshotSize() == right.snapshotSize();
    }

    static String sealedRecord(UUID playerId, String transferId, long epoch, String target, String checksum) {
        return "LOOM_PLAYER_MIGRATION_SEALED player=" + playerId + " transferId=" + transferId
                + " epoch=" + epoch + " target=" + target + " checksum=" + checksum;
    }

    static String checksum(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }

    static void requireLoopback(String host, int port) {
        if (host == null || !(host.equals("localhost") || host.equals("127.0.0.1") || host.equals("::1"))) {
            throw new IllegalArgumentException("player transfer target must be loopback for this experiment");
        }
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("player transfer target port must be between 1 and 65535");
        }
    }

    private static Path playerDataFile(MinecraftServer server, UUID playerId) {
        return server.getPlayerList().playerIo.getPlayerDir().toPath().resolve(playerId + ".dat");
    }

    private static Path statsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_STATS_DIR).resolve(playerId + ".json");
    }

    private static Path advancementsFile(MinecraftServer server, UUID playerId) {
        return server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR).resolve(playerId + ".json");
    }

    private static LoomPlayerSession requireRunning() {
        LoomPlayerSession current = instance;
        if (current == null) {
            throw new IllegalStateException("Loom player migration is disabled or its runtime is unavailable");
        }
        return current;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private <T> CompletableFuture<T> call(UUID playerId, Callable<T> operation) {
        Objects.requireNonNull(playerId, "playerId");
        Objects.requireNonNull(operation, "operation");
        CompletableFuture<T> result;
        CompletableFuture<Void> tail;
        synchronized (this) {
            if (this.closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("player-session runtime is closed"));
            }
            CompletableFuture<Void> previous = this.tails.getOrDefault(playerId, CompletableFuture.completedFuture(null));
            result = previous.handle((ignored, failure) -> null).thenApplyAsync(ignored -> {
                try {
                    return operation.call();
                } catch (CompletionException failure) {
                    throw failure;
                } catch (Exception failure) {
                    throw new CompletionException(failure);
                }
            }, this.executor);
            tail = result.handle((ignored, failure) -> null);
            this.tails.put(playerId, tail);
        }
        tail.whenComplete((ignored, failure) -> this.tails.remove(playerId, tail));
        return result;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (this.closed) {
                return;
            }
            this.closed = true;
        }
        this.executor.shutdown();
        try {
            if (!this.executor.awaitTermination(5, TimeUnit.SECONDS)) {
                this.executor.shutdownNow();
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            this.executor.shutdownNow();
        } finally {
            this.rpc.close();
        }
    }

    public static void closeRuntime() {
        LoomPlayerSession current;
        synchronized (LoomPlayerSession.class) {
            current = instance;
            instance = null;
        }
        if (current != null) {
            current.close();
        }
        DESTINATIONS.clear();
        JOINS.clear();
    }

    static void installForTests(String nodeId, Rpc rpc, ExecutorService executor) {
        synchronized (LoomPlayerSession.class) {
            if (instance != null) {
                throw new IllegalStateException("test player-session runtime is already installed");
            }
            instance = new LoomPlayerSession(nodeId, rpc, executor);
        }
    }

    interface Rpc extends AutoCloseable {
        PlayerSessionView acquire(UUID playerId);
        PlayerSessionView query(UUID playerId);
        PlayerSessionView begin(UUID playerId, long epoch, String target, String transferId);
        PlayerSessionView seal(UUID playerId, String transferId, long epoch, byte[] snapshot, String checksum);
        PlayerSessionView targetReady(UUID playerId, String transferId, long epoch, String checksum);
        PlayerSessionView commit(UUID playerId, String transferId, long epoch, String checksum);
        PlayerSessionView markTransferSent(UUID playerId, String transferId, long epoch, String checksum);
        PrepareJoinResult prepareJoin(UUID playerId, String transferId, long epoch, String checksum,
                                      boolean transferredIntent);
        PlayerSessionView joinComplete(UUID playerId, String transferId, long epoch, String checksum);
        @Override void close();
    }

    private record ClientRpc(PlayerSessionClient client) implements Rpc {
        @Override public PlayerSessionView acquire(UUID id) { return this.client.acquire(id); }
        @Override public PlayerSessionView query(UUID id) { return this.client.query(id); }
        @Override public PlayerSessionView begin(UUID id, long epoch, String target, String transferId) {
            return this.client.begin(id, epoch, target, transferId);
        }
        @Override public PlayerSessionView seal(UUID id, String transferId, long epoch, byte[] snapshot, String checksum) {
            return this.client.seal(id, transferId, epoch, snapshot, checksum);
        }
        @Override public PlayerSessionView targetReady(UUID id, String transferId, long epoch, String checksum) {
            return this.client.targetReady(id, transferId, epoch, checksum);
        }
        @Override public PlayerSessionView commit(UUID id, String transferId, long epoch, String checksum) {
            return this.client.commit(id, transferId, epoch, checksum);
        }
        @Override public PlayerSessionView markTransferSent(UUID id, String transferId, long epoch, String checksum) {
            return this.client.markTransferSent(id, transferId, epoch, checksum);
        }
        @Override public PrepareJoinResult prepareJoin(UUID id, String transferId, long epoch, String checksum,
                                                       boolean transferredIntent) {
            return this.client.prepareJoin(id, transferId, epoch, checksum, transferredIntent);
        }
        @Override public PlayerSessionView joinComplete(UUID id, String transferId, long epoch, String checksum) {
            return this.client.joinComplete(id, transferId, epoch, checksum);
        }
        @Override public void close() { this.client.close(); }
    }

    public static final class JoinAdmission {
        private final UUID playerId;
        private final boolean transferredIntent;
        private final CompletableFuture<JoinContext> future;

        private JoinAdmission(UUID playerId, boolean transferredIntent, CompletableFuture<JoinContext> future) {
            this.playerId = playerId;
            this.transferredIntent = transferredIntent;
            this.future = future;
        }

        public JoinStatus poll() {
            if (!this.future.isDone()) {
                return JoinStatus.PENDING;
            }
            try {
                this.future.join();
                return JoinStatus.READY;
            } catch (CompletionException failure) {
                return JoinStatus.FAILED;
            }
        }

        public UUID playerId() { return this.playerId; }
        public boolean matchesTransferIntent(boolean transferred) { return this.transferredIntent == transferred; }
        JoinContext context() { return this.future.join(); }
        public Throwable failure() {
            try { this.future.join(); return null; }
            catch (CompletionException failure) { return failure.getCause(); }
        }
    }

    public enum JoinStatus { PENDING, READY, FAILED }
    record JoinContext(PlayerSessionView session, boolean transferred, boolean recovery) { }
    record Destination(PlayerSessionView session, LoomPlayerSnapshot source,
                       LoomPlayerSnapshot mapped, LoomPlayerDestination.TargetWorld target) { }
    private record Captured(LoomPlayerSnapshot snapshot) { }
}
