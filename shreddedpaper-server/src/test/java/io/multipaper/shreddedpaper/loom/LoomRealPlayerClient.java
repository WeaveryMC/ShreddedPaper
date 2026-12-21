package io.multipaper.shreddedpaper.loom;

import com.mojang.authlib.GameProfile;
import io.netty.channel.EventLoopGroup;
import io.papermc.paper.configuration.GlobalConfiguration;
import net.minecraft.core.BlockPos;
import net.minecraft.core.Direction;
import net.minecraft.core.HolderLookup;
import net.minecraft.core.LayeredRegistryAccess;
import net.minecraft.core.Registry;
import net.minecraft.core.RegistryAccess;
import net.minecraft.core.UUIDUtil;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.network.Connection;
import net.minecraft.network.ConnectionProtocol;
import net.minecraft.network.DisconnectionDetails;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import net.minecraft.network.protocol.common.ClientboundDisconnectPacket;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.common.ClientboundPingPacket;
import net.minecraft.network.protocol.common.ClientboundTransferPacket;
import net.minecraft.network.protocol.common.ClientboundUpdateTagsPacket;
import net.minecraft.network.protocol.common.ServerboundKeepAlivePacket;
import net.minecraft.network.protocol.common.ServerboundPongPacket;
import net.minecraft.network.protocol.configuration.ClientConfigurationPacketListener;
import net.minecraft.network.protocol.configuration.ClientboundRegistryDataPacket;
import net.minecraft.network.protocol.configuration.ClientboundSelectKnownPacks;
import net.minecraft.network.protocol.configuration.ConfigurationProtocols;
import net.minecraft.network.protocol.configuration.ServerboundFinishConfigurationPacket;
import net.minecraft.network.protocol.configuration.ServerboundSelectKnownPacks;
import net.minecraft.network.protocol.game.ClientGamePacketListener;
import net.minecraft.network.protocol.game.ClientboundBlockUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import net.minecraft.network.protocol.game.ClientboundChunkBatchFinishedPacket;
import net.minecraft.network.protocol.game.ClientboundLoginPacket;
import net.minecraft.network.protocol.game.ClientboundPlayerPositionPacket;
import net.minecraft.network.protocol.game.ClientboundRespawnPacket;
import net.minecraft.network.protocol.game.ClientboundSectionBlocksUpdatePacket;
import net.minecraft.network.protocol.game.GameProtocols;
import net.minecraft.network.protocol.game.ServerboundAcceptTeleportationPacket;
import net.minecraft.network.protocol.game.ServerboundChunkBatchReceivedPacket;
import net.minecraft.network.protocol.game.ServerboundClientTickEndPacket;
import net.minecraft.network.protocol.game.ServerboundConfigurationAcknowledgedPacket;
import net.minecraft.network.protocol.game.ServerboundMovePlayerPacket;
import net.minecraft.network.protocol.game.ServerboundPlayerLoadedPacket;
import net.minecraft.network.protocol.game.ServerboundSetCreativeModeSlotPacket;
import net.minecraft.network.protocol.game.ServerboundUseItemOnPacket;
import net.minecraft.network.protocol.login.ClientLoginPacketListener;
import net.minecraft.network.protocol.login.ClientboundHelloPacket;
import net.minecraft.network.protocol.login.ClientboundLoginCompressionPacket;
import net.minecraft.network.protocol.login.ClientboundLoginDisconnectPacket;
import net.minecraft.network.protocol.login.ClientboundLoginFinishedPacket;
import net.minecraft.network.protocol.login.LoginProtocols;
import net.minecraft.network.protocol.login.ServerboundHelloPacket;
import net.minecraft.network.protocol.login.ServerboundLoginAcknowledgedPacket;
import net.minecraft.resources.RegistryDataLoader;
import net.minecraft.resources.ResourceKey;
import net.minecraft.server.Bootstrap;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.RegistryLayer;
import net.minecraft.server.network.EventLoopGroupHolder;
import net.minecraft.server.packs.resources.ResourceProvider;
import net.minecraft.tags.TagNetworkSerialization;
import net.minecraft.world.InteractionHand;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.level.GameType;
import net.minecraft.world.level.Level;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.phys.BlockHitResult;
import net.minecraft.world.phys.Vec3;
import org.mockito.Mockito;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** A separate-process, loopback-only protocol client used by real gameplay acceptance tests. */
public final class LoomRealPlayerClient {
    private static final long CONNECT_TIMEOUT_SECONDS = 60L;
    private static final long ACTION_TIMEOUT_SECONDS = 45L;
    private static final long AUTO_POLL_MILLIS = 25L;
    private static final long MAX_TRANSFER_TIMEOUT_SECONDS = 86400L;
    private static final int MAIN_HAND_MENU_SLOT = 36;

    private final Options options;
    private final UUID uuid;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean disconnecting = new AtomicBoolean();
    private final AtomicBoolean transferRequested = new AtomicBoolean();
    private final LinkedBlockingQueue<Object> events = new LinkedBlockingQueue<>();
    private final LinkedBlockingQueue<String> stdinLines = new LinkedBlockingQueue<>();

    private EventLoopGroupHolder eventLoopGroupHolder;
    private volatile Session session;
    private RegistryAccess sharedRegistryAccess;
    private Map<ResourceKey<? extends Registry<?>>, List<net.minecraft.core.RegistrySynchronization.PackedRegistryEntry>> sharedRegistryEntries = Map.of();
    private Map<ResourceKey<? extends Registry<?>>, TagNetworkSerialization.NetworkPayload> sharedRegistryTags = Map.of();

    private LoomRealPlayerClient(Options options) {
        this.options = options;
        this.uuid = UUIDUtil.createOfflinePlayerUUID(options.name());
    }

    public static void main(String[] args) {
        Options options = null;
        LoomRealPlayerClient client = null;
        try {
            options = Options.parse(args);
            client = new LoomRealPlayerClient(options);
            client.run();
        } catch (Throwable throwable) {
            String name = options == null ? "<unknown>" : options.name();
            Bootstrap.STDOUT.println("LOOM_REAL_PLAYER ERROR name=" + name + " message=" + diagnostic(throwable));
            Bootstrap.STDOUT.flush();
            throwable.printStackTrace(System.err);
            if (client != null) {
                client.close();
            }
            System.exit(1);
        }
    }

    private void run() throws Exception {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
        this.initializeNetworkConfiguration();

        InetAddress address = InetAddress.getByName(this.options.host());
        if (!address.isLoopbackAddress()) {
            throw new IOException("real player client only supports loopback TCP, got " + address);
        }
        InetSocketAddress socketAddress = new InetSocketAddress(address, this.options.port());
        this.eventLoopGroupHolder = EventLoopGroupHolder.remote(socketAddress, false);
        Session initial = this.openSession(1, SessionPlan.initial(this.options), this.options.host(), this.options.port(),
                socketAddress, 0, false, null);
        this.performSession(initial, null);
        if (this.options.transfer() == null) {
            if (this.options.autoReconnect() != null) {
                this.awaitAutoReconnectAndStdin();
            } else {
                this.awaitStdinAndDisconnect();
            }
        } else {
            this.awaitTransferAndStdin();
        }
    }

    private Session openSession(int id, SessionPlan plan, String host, int port, InetSocketAddress address,
                                int cycle, boolean transfer, Long deadline) throws Exception {
        return this.openSession(id, plan, host, port, address, cycle, transfer, deadline, deadline);
    }

    private Session openSession(int id, SessionPlan plan, String host, int port, InetSocketAddress address,
                                int cycle, boolean transfer, Long deadline, Long connectDeadline) throws Exception {
        Session created = new Session(id, plan, host, port, address, cycle);
        created.attemptStartedAtMs = System.currentTimeMillis();
        long connectTimeoutMillis = connectDeadline == null ? 20_000L : this.remainingMillis(connectDeadline, "connection");
        created.connection = this.connectMillis(address, connectTimeoutMillis);
        created.connectedAtMs = System.currentTimeMillis();
        created.loginListener = this.proxy(ClientLoginPacketListener.class, ConnectionProtocol.LOGIN, created);
        created.configurationListener = this.proxy(ClientConfigurationPacketListener.class, ConnectionProtocol.CONFIGURATION, created);
        created.gameListener = this.proxy(ClientGamePacketListener.class, ConnectionProtocol.PLAY, created);
        this.session = created;
        try {
            if (created.connection == null || !created.connection.isConnected()) {
                throw new IOException("connection closed before initial hello");
            }
            if (transfer) {
                created.connection.initiateServerboundPlayConnection(host, port, LoginProtocols.SERVERBOUND,
                        LoginProtocols.CLIENTBOUND, created.loginListener, true);
            } else {
                created.connection.initiateServerboundPlayConnection(host, port, created.loginListener);
            }
            created.connection.send(new ServerboundHelloPacket(this.options.name(), this.uuid));
        } catch (RuntimeException failure) {
            // A proxy/forwarder may accept then close before the login handshake
            // starts; treat that as a retryable connection failure rather than an NPE.
            this.closeSessionQuietly(created, "Loom real player connection closed before hello");
            throw new IOException("connection closed while starting login: " + diagnostic(failure), failure);
        }
        if (transfer) {
            this.print("LOOM_REAL_PLAYER TRANSFER_CONNECT name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + id + " host=" + host + " port=" + port + " intent=transfer");
        } else if (id > 1) {
            this.print("LOOM_REAL_PLAYER LOGIN_CONNECT name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + id + " host=" + host + " port=" + port + " intent=login");
        }
        return created;
    }

    private void performSession(Session current, Long deadline) throws Exception {
        boolean autoMode = this.options.autoReconnect() != null;
        this.await(current, current.playLogin, deadline, CONNECT_TIMEOUT_SECONDS, "PLAY login");
        TransferOptions transfer = this.options.transfer();
        boolean cycleLogging = current.id > 1 && transfer != null && transfer.cycleMode();
        if (current.id > 1 && !cycleLogging && !autoMode) {
            this.print("LOOM_REAL_PLAYER RECONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + this.dimensionField(current));
        }
        this.await(current, current.initialTeleport, deadline, CONNECT_TIMEOUT_SECONDS, "initial teleport");
        current.connection.send(new ServerboundPlayerLoadedPacket());
        PositionMoveRotation spawn = current.position;
        if (current.plan.expectSpawn()) {
            try {
                this.requireClose(spawn.position().x, current.plan.x(), "spawn x");
                this.requireClose(spawn.position().y, current.plan.y(), "spawn y");
                this.requireClose(spawn.position().z, current.plan.z(), "spawn z");
            } catch (IOException mismatch) {
                if (autoMode) {
                    // A wrong restored spawn means the target is not the expected live player;
                    // fail loudly instead of retrying silently until the reconnect deadline.
                    this.fail(mismatch.getMessage(), null);
                }
                throw mismatch;
            }
        }
        if (current.gameType != GameType.CREATIVE) {
            throw new IOException("expected creative mode for real inventory placement, got " + current.gameType);
        }
        current.joined = true;
        if (autoMode && current.reconnectAttempt > 0) {
            this.printReconnectTiming(current);
        }
        if (current.id == 1) {
            this.print("LOOM_REAL_PLAYER READY name=" + this.options.name() + " uuid=" + this.uuid
                    + this.dimensionField(current) + " x=" + spawn.position().x + " y=" + spawn.position().y
                    + " z=" + spawn.position().z);
        } else {
            this.throwIfJoinFailed(current);
            String cycle = cycleLogging ? " cycle=" + current.cycle : "";
            String autoFields = autoMode
                    ? " attempt=" + current.reconnectAttempt + " host=" + current.host + " port=" + current.port
                    : "";
            if (autoMode) {
                this.print("LOOM_REAL_PLAYER RECONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                        + " session=" + current.id + autoFields + " x=" + spawn.position().x + " y=" + spawn.position().y
                        + " z=" + spawn.position().z + " t_ms=" + System.currentTimeMillis()
                        + this.dimensionField(current));
                this.print("LOOM_REAL_PLAYER JOINED name=" + this.options.name() + " uuid=" + this.uuid
                        + " session=" + current.id + autoFields + " x=" + spawn.position().x + " y=" + spawn.position().y
                        + " z=" + spawn.position().z + " t_ms=" + System.currentTimeMillis()
                        + this.dimensionField(current));
            } else {
                if (cycleLogging) {
                    this.print("LOOM_REAL_PLAYER RECONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                            + " session=" + current.id + cycle + " x=" + spawn.position().x + " y=" + spawn.position().y
                            + " z=" + spawn.position().z + this.dimensionField(current));
                }
                this.print("LOOM_REAL_PLAYER TRANSFERRED_READY name=" + this.options.name() + " uuid=" + this.uuid
                        + " session=" + current.id + cycle + " x=" + spawn.position().x + " y=" + spawn.position().y
                        + " z=" + spawn.position().z + this.dimensionField(current));
            }
        }
        if (!current.plan.place()) {
            return;
        }

        this.moveNearTarget(current);
        current.connection.send(new ServerboundSetCreativeModeSlotPacket(MAIN_HAND_MENU_SLOT, new ItemStack(Blocks.GOLD_BLOCK)));
        BlockPos below = current.target.below();
        BlockHitResult hit = new BlockHitResult(
                new Vec3(current.target.getX() + 0.5D, current.target.getY(), current.target.getZ() + 0.5D),
                Direction.UP, below, false);
        current.connection.send(new ServerboundUseItemOnPacket(InteractionHand.MAIN_HAND, hit, 0));
        try {
            this.await(current, current.placed, null, ACTION_TIMEOUT_SECONDS, "gold_block server block update");
        } catch (AutoReconnectAbortException abort) {
            throw abort;
        } catch (IOException failure) {
            if (autoMode) {
                this.fail(failure.getMessage(), null);
            }
            throw failure;
        }
        this.throwIfJoinFailed(current);
        if (current.id == 1) {
            this.print("LOOM_REAL_PLAYER PLACED name=" + this.options.name() + " x=" + current.target.getX()
                    + " y=" + current.target.getY() + " z=" + current.target.getZ()
                    + this.dimensionField(current));
        } else if (autoMode) {
            this.print("LOOM_REAL_PLAYER RECONNECTED_PLACED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + " attempt=" + current.reconnectAttempt
                    + " x=" + current.target.getX() + " y=" + current.target.getY() + " z=" + current.target.getZ()
                    + " t_ms=" + System.currentTimeMillis() + this.dimensionField(current));
        } else {
            this.print("LOOM_REAL_PLAYER TRANSFERRED_PLACED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + " x=" + current.target.getX() + " y=" + current.target.getY()
                    + " z=" + current.target.getZ() + this.dimensionField(current));
        }
    }

    private void printReconnectTiming(Session current) {
        long now = System.currentTimeMillis();
        long teleport = current.initialTeleportAtMs;
        this.print("LOOM_REAL_PLAYER RECONNECT_TIMING name=" + this.options.name() + " uuid=" + this.uuid
                + " session=" + current.id + " attempt=" + current.reconnectAttempt
                + " connect_ms=" + durationMillis(current.attemptStartedAtMs, current.connectedAtMs)
                + " login_ms=" + durationMillis(current.connectedAtMs, current.loginFinishedAtMs)
                + " config_ms=" + durationMillis(current.loginFinishedAtMs, current.configurationFinishedAtMs)
                + " play_ms=" + durationMillis(current.configurationFinishedAtMs, current.playLoginAtMs)
                + " teleport_ms=" + durationMillis(current.playLoginAtMs, teleport)
                + " total_ms=" + durationMillis(current.attemptStartedAtMs, teleport > 0L ? teleport : now)
                + " t_ms=" + now);
    }

    private static long durationMillis(long fromMs, long toMs) {
        if (fromMs <= 0L || toMs < fromMs) {
            return -1L;
        }
        return toMs - fromMs;
    }

    private void printTeleportMarkers(Session current, PositionMoveRotation position) {
        long now = System.currentTimeMillis();
        boolean respawn = current.respawnPending;
        ResourceKey<Level> previous = current.respawnPreviousDimension;
        long respawnAt = current.respawnAtMs;
        boolean dimensionChanged = respawn && (previous == null || !previous.equals(current.dimension));
        String dimension = dimensionId(current.dimension);
        String coordinates = " x=" + position.position().x + " y=" + position.position().y
                + " z=" + position.position().z;
        long respawnToPositionMs = respawnAt <= 0L ? -1L : Math.max(0L, now - respawnAt);
        if (dimensionChanged) {
            this.print("LOOM_REAL_PLAYER DIMENSION name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + " dimension=" + dimension
                    + (previous == null ? "" : " previous_dimension=" + dimensionId(previous))
                    + coordinates + " respawn_to_position_ms=" + respawnToPositionMs
                    + " t_ms=" + now);
        }
        String cause = respawn ? (dimensionChanged ? "dimension_change" : "respawn") : "server_teleport";
        this.print("LOOM_REAL_PLAYER TELEPORTED name=" + this.options.name() + " uuid=" + this.uuid
                + " session=" + current.id + " dimension=" + dimension
                + (previous == null ? "" : " previous_dimension=" + dimensionId(previous))
                + " cause=" + cause + coordinates
                + (respawn ? " respawn_to_position_ms=" + respawnToPositionMs : "")
                + " t_ms=" + now);
        current.respawnPending = false;
        current.respawnAtMs = 0L;
        current.respawnPreviousDimension = null;
    }

    private static String dimensionId(ResourceKey<Level> dimension) {
        return dimension == null ? "unknown" : dimension.identifier().toString();
    }

    private String dimensionField(Session current) {
        return " dimension=" + dimensionId(current.dimension);
    }

    private void initializeNetworkConfiguration() throws ReflectiveOperationException {
        if (GlobalConfiguration.get() != null) {
            return;
        }
        GlobalConfiguration configuration = new GlobalConfiguration();
        configuration.packetLimiter = configuration.new PacketLimiter();
        // Paper applies this counter to a headless NMS client too. Normal chunk sync
        // exceeds the default rate and makes the client kick itself with an invalid
        // outbound disconnect packet. This is not a server-side rate-limit change.
        configuration.packetLimiter.allPackets = new GlobalConfiguration.PacketLimiter.PacketLimit(
                0.0, 0.0, GlobalConfiguration.PacketLimiter.PacketLimit.ViolateAction.DROP);
        configuration.packetLimiter.overrides = Map.of();
        configuration.misc = configuration.new Misc();
        Field instance = GlobalConfiguration.class.getDeclaredField("instance");
        instance.setAccessible(true);
        instance.set(null, configuration);

        // ShreddedPaper's Connection and Paper's ItemComponentSanitizer consult the static
        // server even for client-side NMS sockets. Supply only thread-query defaults and the
        // synchronized registry; no server world, PlayerList, or simulated player is created.
        Field server = MinecraftServer.class.getDeclaredField("SERVER");
        server.setAccessible(true);
        if (server.get(null) == null) {
            server.set(null, Mockito.mock(MinecraftServer.class, invocation -> {
                if (invocation.getMethod().getName().equals("registryAccess")) {
                    return this.session == null ? null : this.session.registryAccess;
                }
                return Mockito.RETURNS_DEFAULTS.answer(invocation);
            }));
        }
    }

    private Connection connect(InetSocketAddress address) throws Exception {
        return this.connectMillis(address, 20_000L);
    }

    private Connection connect(InetSocketAddress address, long timeoutSeconds) throws Exception {
        return this.connectMillis(address, TimeUnit.SECONDS.toMillis(timeoutSeconds));
    }

    private Connection connectMillis(InetSocketAddress address, long timeoutMillis) throws Exception {
        CompletableFuture<Connection> attempt = CompletableFuture.supplyAsync(
                () -> Connection.connectToServer(address, this.eventLoopGroupHolder, null), runnable -> {
                    Thread thread = new Thread(runnable, "loom-real-player-connect");
                    thread.setDaemon(true);
                    thread.start();
                });
        try {
            return attempt.get(Math.max(1L, timeoutMillis), TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException exception) {
            throw new IOException("timed out after " + timeoutMillis + "ms connecting to loopback " + address, exception);
        } catch (java.util.concurrent.ExecutionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof Exception nested) {
                throw nested;
            }
            throw exception;
        }
    }

    private void moveNearTarget(Session current) throws Exception {
        this.throwIfFailed();
        this.throwIfJoinFailed(current);
        double destinationX = current.target.getX() - 0.5D;
        // In auto-reconnect mode use the live spawn Y so a reconnect without
        // --reconnect-spawn does not move relative to a placeholder plan value and
        // trigger a correction. Non-auto transfer/recovery paths keep plan.y().
        double destinationY = this.options.autoReconnect() != null
                ? current.position.position().y
                : current.plan.y();
        double destinationZ = current.target.getZ() - 0.5D;
        Vec3 lookFrom = new Vec3(destinationX, destinationY + 1.62D, destinationZ);
        Vec3 lookDelta = new Vec3(current.target.getX() + 0.5D, current.target.getY(), current.target.getZ() + 0.5D).subtract(lookFrom);
        float yaw = (float) (Math.atan2(-lookDelta.x, lookDelta.z) * 180.0D / Math.PI);
        float pitch = (float) (-Math.atan2(lookDelta.y, Math.sqrt(lookDelta.x * lookDelta.x + lookDelta.z * lookDelta.z)) * 180.0D / Math.PI);
        // Send exactly one position-bearing packet. Minecraft 26.3 rejects a second
        // one in the same player tick, even when a timer appears to space packets out.
        current.connection.send(new ServerboundMovePlayerPacket.PosRot(
                destinationX, destinationY, destinationZ, yaw, pitch, true, false));
        current.connection.send(ServerboundClientTickEndPacket.INSTANCE);
        current.position = new PositionMoveRotation(
                new Vec3(destinationX, destinationY, destinationZ), Vec3.ZERO, yaw, pitch);
    }

    private void awaitTransferAndStdin() throws Exception {
        this.startStdinReader();
        long requiredDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(this.options.transfer().timeoutSeconds());
        long nextHeartbeat = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            this.throwIfFailed();
            Session current = this.session;
            if (!current.connection.isConnected()) {
                current.connection.handleDisconnection();
            }
            if (current.joinFailed) {
                this.awaitJoinRetry(current, requiredDeadline);
                continue;
            }
            if (current.connection.isConnected() && current.playLogin.getCount() == 0L
                    && !current.expectedTransferDisconnect && current.gameType != null) {
                long now = System.nanoTime();
                if (now >= nextHeartbeat) {
                    current.connection.send(ServerboundClientTickEndPacket.INSTANCE);
                    nextHeartbeat = now + TimeUnit.SECONDS.toNanos(5);
                }
            }
            Object event = this.events.poll(250L, TimeUnit.MILLISECONDS);
            if (event instanceof StdinRequest) {
                String command = ((StdinRequest) event).line();
                if (this.shouldAbortJoin(current, command)) {
                    this.abortFailedJoin(current);
                    this.awaitJoinRetry(current, requiredDeadline);
                    continue;
                }
                if (command.equals("reconnect")) {
                    this.reconnectAfterRecovery();
                    continue;
                }
                if (this.options.transfer().requireTransfer() && !this.requiredTransfersComplete(current)) {
                    throw new IOException("stdin disconnect requested before required transfer completed");
                }
                this.disconnectCurrent();
                return;
            }
            if (event instanceof TransferRequest request) {
                long deadline = this.options.transfer().requireTransfer() ? requiredDeadline
                        : System.nanoTime() + TimeUnit.SECONDS.toNanos(this.options.transfer().timeoutSeconds());
                this.followTransfer(request, deadline);
                continue;
            }
            if (event != null) {
                throw new IOException("unexpected client event " + event);
            }
            if (!current.joinFailed && !current.connection.isConnected()
                    && !this.isExpectedTransferDisconnect(current)) {
                throw new IOException("connection closed before stdin disconnect request");
            }
            if (this.options.transfer().requireTransfer() && !this.requiredTransfersComplete(current)
                    && System.nanoTime() >= requiredDeadline) {
                throw new IOException("timed out after " + this.options.transfer().timeoutSeconds()
                        + "s waiting for required transfer and PLAY reconnection");
            }
        }
    }

    private void followTransfer(TransferRequest request, long deadline) throws Exception {
        Session previous = this.session;
        TransferOptions transfer = this.options.transfer();
        boolean validCycle = transfer.cycleMode()
                ? request.cycle() == previous.cycle + 1 && request.cycle() <= transfer.transferCycles()
                : previous.id == 1 && request.cycle() == 1;
        if (request.sourceSession() != previous.id || !this.isExpectedTransferDisconnect(previous) || !validCycle) {
            throw new IOException("unexpected transfer request for session " + previous.id);
        }
        if (previous.connection.isConnected()) {
            previous.connection.disconnect(Component.literal("Loom real player following server transfer"));
        }
        if (transfer.pauseBeforeTransfer()) {
            this.print("LOOM_REAL_PLAYER TRANSFER_HOLD name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + previous.id + " host=" + request.host() + " port=" + request.port());
            this.awaitTransferResume(deadline);
        }
        SessionPlan plan = SessionPlan.afterTransfer(this.options, transfer, request.cycle());
        Session transferred = this.openSession(previous.id + 1, plan, request.host(), request.port(), request.address(),
                request.cycle(), transfer.transferIntent(request.cycle()), deadline);
        try {
            this.performSession(transferred, deadline);
        } catch (JoinFailureException ignored) {
            this.awaitJoinRetry(transferred, deadline);
        }
        if (transfer.cycleMode()) {
            this.transferRequested.set(false);
        }
    }

    private boolean requiredTransfersComplete(Session current) {
        TransferOptions transfer = this.options.transfer();
        return transfer.cycleMode() ? current.cycle >= transfer.transferCycles() : current.id > 1;
    }

    private void awaitJoinRetry(Session previous, long deadline) throws Exception {
        JoinFailureRecovery recovery = this.joinFailureRecovery(previous);
        while (!previous.joinDisconnected.await(100L, TimeUnit.MILLISECONDS)) {
            if (!previous.connection.isConnected()) {
                previous.connection.handleDisconnection();
            }
            this.throwIfFailed();
            Object event = this.events.poll();
            if (event instanceof StdinRequest request && request.line().equals("abort-join")) {
                this.abortFailedJoin(previous);
            } else if (event != null) {
                this.events.offer(event);
            }
            if (System.nanoTime() >= deadline) {
                throw new IOException("timed out waiting for failed target connection to close");
            }
        }
        this.print("LOOM_REAL_PLAYER JOIN_RETRY_WAIT name=" + this.options.name() + " uuid=" + this.uuid
                + " session=" + previous.id + " retry=" + recovery.retry + " restore=" + recovery.restore
                + " replay=none");
        while (System.nanoTime() < deadline) {
            this.throwIfFailed();
            Object event = this.events.poll(100L, TimeUnit.MILLISECONDS);
            if (event instanceof StdinRequest request && request.line().equals("retry-join")) {
                this.retryJoin(previous, recovery, deadline);
                return;
            }
            if (event instanceof StdinRequest request && request.line().equals("abort-join")) {
                // The runner may issue abort-join after the server already closed the session.
                continue;
            }
            if (event != null) {
                throw new IOException("expected retry-join after target disconnect, got " + event);
            }
        }
        throw new IOException("timed out waiting for retry-join after target disconnect");
    }

    private boolean shouldAbortJoin(Session current, String command) {
        TransferOptions transfer = this.options.transfer();
        return current.id == 2 && command.equals("abort-join")
                && transfer != null && transfer.joinFailureRecovery() != null;
    }

    private void abortFailedJoin(Session current) {
        current.joinFailed = true;
        current.connection.disconnect(Component.literal("Loom real player aborting failed target join"));
    }

    private JoinFailureRecovery joinFailureRecovery(Session previous) throws IOException {
        TransferOptions transfer = this.options.transfer();
        if (previous != this.session || previous.id != 2 || !previous.joinFailed || transfer == null
                || transfer.joinFailureRecovery() == null) {
            throw new IOException("join retry requires a failed first target session and explicit recovery mode");
        }
        return transfer.joinFailureRecovery();
    }

    private void retryJoin(Session previous, JoinFailureRecovery recovery, long deadline) throws Exception {
        if (this.joinFailureRecovery(previous) != recovery) {
            throw new IOException("join retry session changed while waiting for retry-join");
        }
        SessionPlan plan = recovery.plan(previous);
        Session retried = this.openSession(3, plan, previous.host, previous.port, previous.address,
                previous.cycle, recovery.transferIntent(), deadline);
        this.print("LOOM_REAL_PLAYER JOIN_RETRY_CONNECT name=" + this.options.name() + " uuid=" + this.uuid
                + " session=" + retried.id + " host=" + retried.host + " port=" + retried.port
                + " retry=" + recovery.retry + " restore=" + recovery.restore + " replay=none");
        this.performSession(retried, deadline);
    }

    private void awaitTransferResume(long deadline) throws Exception {
        while (System.nanoTime() < deadline) {
            this.throwIfFailed();
            Object event = this.events.poll(100L, TimeUnit.MILLISECONDS);
            if (event instanceof StdinRequest request && request.line().equals("resume-transfer")) {
                return;
            }
            if (event != null) {
                throw new IOException("expected resume-transfer before recovery LOGIN, got " + event);
            }
        }
        throw new IOException("timed out waiting for resume-transfer before recovery LOGIN");
    }

    private void reconnectAfterRecovery() throws Exception {
        TransferOptions transfer = this.options.transfer();
        Session previous = this.session;
        if (!transfer.recoveryLogin() || previous.id != 2 || !previous.connection.isConnected()) {
            throw new IOException("ordinary post-JoinComplete reconnect is only valid after recovery on session 2");
        }
        previous.expectedTransferDisconnect = true;
        previous.connection.disconnect(Component.literal("Loom real player post-JoinComplete reconnect"));
        SessionPlan plan = SessionPlan.afterRecoveryReconnect(transfer, previous);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CONNECT_TIMEOUT_SECONDS);
        Session reconnected = this.openSession(3, plan, previous.host, previous.port, previous.address,
                previous.cycle, false, deadline);
        this.performSession(reconnected, deadline);
    }

    private boolean handleAutoReconnectDisconnect(Session current, String protocol, boolean kickedByServer, String reason) {
        if (this.options.autoReconnect() == null || this.session != current || this.disconnecting.get()
                || current.expectedTransferDisconnect) {
            return false;
        }
        if (!current.autoAbort) {
            current.autoAbortProtocol = protocol;
            current.autoAbortKicked = kickedByServer;
            current.autoAbortDetail = reason == null ? "" : reason;
            current.autoAbort = true;
        }
        return true;
    }

    private void throwIfAutoAborted(Session current) throws AutoReconnectAbortException {
        if (current.autoAbort) {
            throw new AutoReconnectAbortException(current.autoAbortProtocol, current.autoAbortKicked, current.autoAbortDetail);
        }
    }

    private void startAutoStdinReader() {
        Thread reader = new Thread(() -> {
            try {
                BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                String line;
                while (!this.disconnecting.get() && (line = bufferedReader.readLine()) != null) {
                    this.stdinLines.offer(line);
                }
                this.stdinLines.offer("");
            } catch (IOException exception) {
                this.fail("failed reading stdin", exception);
                this.stdinLines.offer("");
            }
        }, "loom-real-player-auto-stdin");
        reader.setDaemon(true);
        reader.start();
    }

    private void awaitAutoReconnectAndStdin() throws Exception {
        this.startAutoStdinReader();
        while (true) {
            Session current = this.session;
            try {
                while (true) {
                    this.throwIfFailed();
                    if (!current.connection.isConnected()) {
                        current.connection.handleDisconnection();
                    }
                    this.throwIfAutoAborted(current);
                    String line = this.stdinLines.poll(AUTO_POLL_MILLIS, TimeUnit.MILLISECONDS);
                    if (line != null) {
                        this.disconnectCurrent();
                        return;
                    }
                }
            } catch (AutoReconnectAbortException abort) {
                long disconnectedAt = System.currentTimeMillis();
                String cause = abort.kickedByServer ? "kick" : "connection_lost";
                this.print("LOOM_REAL_PLAYER KICKED name=" + this.options.name() + " uuid=" + this.uuid
                        + " session=" + current.id + " cause=" + cause + " protocol=" + abort.protocol
                        + " reason=" + sanitizeMarkerValue(abort.getMessage()) + " t_ms=" + disconnectedAt);
                this.closeSessionQuietly(current, "Loom real player auto reconnect after disconnect");
                if (!this.reconnectLoop(current, disconnectedAt)) {
                    this.closeEventLoopGroup();
                    return;
                }
            }
        }
    }

    private boolean reconnectLoop(Session previous, long disconnectedAtMs) throws Exception {
        AutoReconnectOptions auto = this.options.autoReconnect();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(auto.timeoutSeconds());
        int nextSessionId = previous.id + 1;
        String targetHost = this.options.host();
        int targetPort = this.options.port();
        int attempts = 0;
        while (true) {
            String cancel = this.stdinLines.poll();
            if (cancel != null) {
                long now = System.currentTimeMillis();
                this.print("LOOM_REAL_PLAYER RECONNECT_CANCELLED name=" + this.options.name() + " uuid=" + this.uuid
                        + " attempts=" + attempts + " t_ms=" + now);
                this.print("LOOM_REAL_PLAYER DISCONNECTED name=" + this.options.name());
                return false;
            }
            if (auto.targetFile() != null) {
                ReconnectTarget fromFile = readReconnectTarget(auto.targetFile());
                if (fromFile != null && (!fromFile.host().equals(targetHost) || fromFile.port() != targetPort)) {
                    targetHost = fromFile.host();
                    targetPort = fromFile.port();
                    this.print("LOOM_REAL_PLAYER RECONNECT_TARGET name=" + this.options.name() + " uuid=" + this.uuid
                            + " host=" + targetHost + " port=" + targetPort + " source=file t_ms=" + System.currentTimeMillis());
                }
            }
            if (System.nanoTime() >= deadline) {
                long now = System.currentTimeMillis();
                this.print("LOOM_REAL_PLAYER RECONNECT_TIMEOUT name=" + this.options.name() + " uuid=" + this.uuid
                        + " attempts=" + attempts + " elapsed_ms=" + (now - disconnectedAtMs) + " t_ms=" + now);
                throw new IOException("auto reconnect timed out after " + auto.timeoutSeconds() + "s and " + attempts + " attempts");
            }
            InetSocketAddress address;
            try {
                InetAddress resolved = InetAddress.getByName(targetHost);
                if (!resolved.isLoopbackAddress()) {
                    throw new IOException("real player client only supports loopback TCP, got " + targetHost);
                }
                address = new InetSocketAddress(resolved, targetPort);
            } catch (IOException invalidTarget) {
                long now = System.currentTimeMillis();
                this.print("LOOM_REAL_PLAYER RECONNECT_ATTEMPT_FAILED name=" + this.options.name() + " uuid=" + this.uuid
                        + " n=" + attempts + " cause=invalid_target reason=" + sanitizeMarkerValue(invalidTarget.getMessage())
                        + " elapsed_ms=0 t_ms=" + now);
                this.sleepBeforeNextReconnect(auto.intervalMillis(), auto, targetHost, targetPort);
                continue;
            }
            attempts++;
            long attemptStart = System.currentTimeMillis();
            long attemptStartNs = System.nanoTime();
            this.print("LOOM_REAL_PLAYER RECONNECT_ATTEMPT name=" + this.options.name() + " uuid=" + this.uuid
                    + " n=" + attempts + " host=" + targetHost + " port=" + targetPort + " t_ms=" + attemptStart);
            long attemptDeadline = Math.min(deadline, attemptStartNs + TimeUnit.MILLISECONDS.toNanos(auto.attemptTimeoutMillis()));
            long connectDeadline = Math.min(attemptDeadline,
                    attemptStartNs + TimeUnit.MILLISECONDS.toNanos(auto.connectTimeoutMillis()));
            Session attempt = null;
            boolean retryImmediately = false;
            try {
                attempt = this.openSession(nextSessionId, SessionPlan.afterAutoReconnect(auto, previous),
                        targetHost, targetPort, address, 0, false, attemptDeadline, connectDeadline);
                attempt.reconnectAttempt = attempts;
                this.performSession(attempt, attemptDeadline);
                return true;
            } catch (AutoReconnectAbortException abort) {
                long now = System.currentTimeMillis();
                if (isJoinedAttempt(attempt)) {
                    // The session already emitted RECONNECTED/JOINED, so a later
                    // disconnect is an established-session loss, not a failed attempt.
                    String cause = abort.kickedByServer ? "kick" : "connection_lost";
                    this.print("LOOM_REAL_PLAYER KICKED name=" + this.options.name() + " uuid=" + this.uuid
                            + " session=" + attempt.id + " cause=" + cause + " protocol=" + abort.protocol
                            + " reason=" + sanitizeMarkerValue(abort.getMessage()) + " t_ms=" + now);
                    this.closeSessionQuietly(attempt, "Loom real player auto reconnect after disconnect");
                    previous = attempt;
                    nextSessionId = attempt.id + 1;
                    disconnectedAtMs = now;
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(auto.timeoutSeconds());
                    attempts = 0;
                    continue;
                }
                this.print("LOOM_REAL_PLAYER RECONNECT_ATTEMPT_FAILED name=" + this.options.name() + " uuid=" + this.uuid
                        + " n=" + attempts + " cause=" + (abort.kickedByServer ? "kick" : "connection_lost")
                        + " reason=" + sanitizeMarkerValue(abort.getMessage()) + " elapsed_ms=" + (now - attemptStart)
                        + " t_ms=" + now);
                this.closeSessionQuietly(attempt, "Loom real player reconnect attempt aborted");
            } catch (IOException failure) {
                if (this.failure.get() != null) {
                    throw failure;
                }
                if (isJoinedAttempt(attempt)) {
                    this.fail(failure.getMessage(), failure);
                    throw failure;
                }
                long now = System.currentTimeMillis();
                boolean targetChanged = failure instanceof ReconnectTargetChangedException;
                this.print("LOOM_REAL_PLAYER RECONNECT_ATTEMPT_FAILED name=" + this.options.name() + " uuid=" + this.uuid
                        + " n=" + attempts + " cause=" + (targetChanged ? "target_changed" : attemptFailureCause(failure))
                        + " reason=" + sanitizeMarkerValue(failure.getMessage()) + " elapsed_ms=" + (now - attemptStart)
                        + " t_ms=" + now);
                this.closeSessionQuietly(attempt, "Loom real player reconnect attempt failed");
                retryImmediately = targetChanged;
            } catch (Exception failure) {
                this.fail(failure.getMessage(), failure);
                throw failure;
            }
            if (!retryImmediately) {
                this.sleepBeforeNextReconnect(auto.intervalMillis(), auto, targetHost, targetPort);
            }
        }
    }

    private boolean sleepBeforeNextReconnect(long intervalMillis, AutoReconnectOptions auto,
                                             String currentHost, int currentPort) throws InterruptedException {
        long sleepDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(intervalMillis);
        while (true) {
            long remaining = sleepDeadline - System.nanoTime();
            if (remaining <= 0L) {
                return true;
            }
            long slice = Math.min(TimeUnit.NANOSECONDS.toMillis(remaining) + 1L, AUTO_POLL_MILLIS);
            String line = this.stdinLines.poll(slice, TimeUnit.MILLISECONDS);
            if (line != null) {
                this.stdinLines.offer(line);
                return false;
            }
            if (auto != null && auto.targetFile() != null) {
                ReconnectTarget target = readReconnectTarget(auto.targetFile());
                if (target != null && (!target.host().equals(currentHost) || target.port() != currentPort)) {
                    // Wake immediately so the next loop iteration reads and logs the new target.
                    return true;
                }
            }
        }
    }

    private static boolean isJoinedAttempt(Session attempt) {
        return attempt != null && attempt.joined;
    }

    private void closeSessionQuietly(Session session, String message) {
        if (session == null || session.connection == null) {
            return;
        }
        try {
            if (session.connection.isConnected()) {
                session.connection.disconnect(Component.literal(message));
            } else {
                session.connection.handleDisconnection();
            }
        } catch (RuntimeException ignored) {
            // The reconnect loop treats a failed cleanup as a failed attempt.
        }
    }

    private static String attemptFailureCause(IOException failure) {
        String message = failure.getMessage() == null ? "" : failure.getMessage();
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("timed out")) {
            return "timeout";
        }
        if (lower.contains("refused")) {
            return "connection_refused";
        }
        if (lower.contains("throttled")) {
            return "throttled";
        }
        return "connect_failed";
    }

    private static String sanitizeMarkerValue(String value) {
        if (value == null || value.isEmpty()) {
            return "none";
        }
        String sanitized = value.replaceAll("\\s+", "_");
        return sanitized.length() <= 200 ? sanitized : sanitized.substring(0, 200);
    }

    private static ReconnectTarget readReconnectTarget(Path file) {
        try {
            if (!Files.isRegularFile(file)) {
                return null;
            }
            return parseReconnectTarget(Files.readString(file, StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException exception) {
            return null;
        }
    }

    private static ReconnectTarget parseReconnectTarget(String text) {
        if (text == null) {
            return null;
        }
        for (String raw : text.split("\\R")) {
            String line = raw.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String host;
            String portText;
            int space = line.indexOf(' ');
            int colon = line.lastIndexOf(':');
            if (space > 0) {
                host = line.substring(0, space).trim();
                portText = line.substring(space + 1).trim();
                if (portText.contains(" ")) {
                    return null;
                }
            } else if (colon > 0) {
                host = line.substring(0, colon).trim();
                portText = line.substring(colon + 1).trim();
            } else {
                return null;
            }
            if (host.isEmpty() || portText.isEmpty()) {
                return null;
            }
            try {
                int port = Integer.parseInt(portText);
                if (port < 1 || port > 65535) {
                    return null;
                }
                return new ReconnectTarget(host, port);
            } catch (NumberFormatException exception) {
                return null;
            }
        }
        return null;
    }

    private void startStdinReader() {
        Thread reader = new Thread(() -> {
            try {
                BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                String line;
                while (!this.disconnecting.get() && (line = bufferedReader.readLine()) != null) {
                    this.events.offer(new StdinRequest(line));
                }
                this.events.offer(new StdinRequest(""));
            } catch (IOException exception) {
                this.fail("failed reading stdin", exception);
                this.events.offer(new StdinRequest(""));
            }
        }, "loom-real-player-stdin");
        reader.setDaemon(true);
        reader.start();
    }

    private void awaitStdinAndDisconnect() throws Exception {
        Session current = this.session;
        LinkedBlockingQueue<String> input = new LinkedBlockingQueue<>();
        Thread reader = new Thread(() -> {
            try {
                String line = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).readLine();
                input.offer(line == null ? "" : line);
            } catch (IOException exception) {
                this.fail("failed reading stdin", exception);
                input.offer("");
            }
        }, "loom-real-player-stdin");
        reader.setDaemon(true);
        reader.start();
        while (true) {
            this.throwIfFailed();
            if (!current.connection.isConnected()) {
                throw new IOException("connection closed before stdin disconnect request");
            }
            if (input.poll(250L, TimeUnit.MILLISECONDS) != null) {
                break;
            }
        }
        this.disconnectCurrent();
    }

    private void disconnectCurrent() {
        Session current = this.session;
        this.disconnecting.set(true);
        current.connection.disconnect(Component.literal("Loom real player client disconnect requested"));
        if (this.options.transfer() == null) {
            this.print("LOOM_REAL_PLAYER DISCONNECTED name=" + this.options.name());
        } else {
            this.print("LOOM_REAL_PLAYER DISCONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id);
        }
        this.closeEventLoopGroup();
    }

    private void handleLogin(Session current, String method, Object[] args) {
        switch (method) {
            case "handleCompression" -> {
                int threshold = ((ClientboundLoginCompressionPacket) args[0]).getCompressionThreshold();
                current.connection.setupCompression(threshold, true);
            }
            case "handleLoginFinished" -> {
                ClientboundLoginFinishedPacket packet = (ClientboundLoginFinishedPacket) args[0];
                GameProfile profile = packet.gameProfile();
                if (!this.uuid.equals(profile.id()) || !this.options.name().equals(profile.name())) {
                    throw new IllegalStateException("server accepted unexpected profile " + profile);
                }
                current.connection.setupInboundProtocol(ConfigurationProtocols.CLIENTBOUND, current.configurationListener);
                current.connection.send(ServerboundLoginAcknowledgedPacket.INSTANCE);
                current.connection.setupOutboundProtocol(ConfigurationProtocols.SERVERBOUND);
                current.loginFinishedAtMs = System.currentTimeMillis();
            }
            case "handleHello" -> {
                ClientboundHelloPacket hello = (ClientboundHelloPacket) args[0];
                throw new IllegalStateException("offline-mode client received encryption/authentication request; authenticate="
                        + hello.shouldAuthenticate());
            }
            case "handleDisconnect" -> {
                if (!this.isExpectedTransferDisconnect(current)) {
                    String reason = "server disconnected during LOGIN: "
                            + ((ClientboundLoginDisconnectPacket) args[0]).reason().getString();
                    if (!this.handleAutoReconnectDisconnect(current, "LOGIN", true, reason)) {
                        this.fail(reason, null);
                    }
                }
            }
            default -> {
                // Other login queries are optional for an unmodded, offline-mode client.
            }
        }
    }

    private void handleConfiguration(Session current, String method, Object[] args) throws Exception {
        switch (method) {
            case "handleSelectKnownPacks" -> {
                ClientboundSelectKnownPacks packet = (ClientboundSelectKnownPacks) args[0];
                if (current.id > 1 || !packet.knownPacks().isEmpty()) {
                    current.registryEntries.clear();
                    current.registryTags.clear();
                }
                // No resource pack is installed in this minimal process. Advertise no known packs so
                // the server sends every synchronized registry with real contents.
                current.connection.send(new ServerboundSelectKnownPacks(List.of()));
            }
            case "handleRegistryData" -> {
                ClientboundRegistryDataPacket packet = (ClientboundRegistryDataPacket) args[0];
                current.registryEntries.put(packet.registry(), List.copyOf(packet.entries()));
            }
            case "handleUpdateTags" -> {
                ClientboundUpdateTagsPacket packet = (ClientboundUpdateTagsPacket) args[0];
                current.registryTags.putAll(packet.tags());
            }
            case "handleConfigurationFinished" -> this.finishConfiguration(current);
            case "handleKeepAlive" -> current.connection.send(new ServerboundKeepAlivePacket(
                    ((ClientboundKeepAlivePacket) args[0]).getId()));
            case "handlePing" -> current.connection.send(new ServerboundPongPacket(((ClientboundPingPacket) args[0]).getId()));
            case "handleTransfer" -> this.requestTransfer(current, (ClientboundTransferPacket) args[0]);
            case "handleDisconnect" -> {
                if (!this.isExpectedTransferDisconnect(current)) {
                    String reason = "server disconnected during CONFIGURATION: "
                            + ((ClientboundDisconnectPacket) args[0]).reason().getString();
                    if (!this.handleAutoReconnectDisconnect(current, "CONFIGURATION", true, reason)) {
                        this.fail(reason, null);
                    }
                }
            }
            default -> {
                // Registry-independent feature flags and optional resource-pack messages need no action.
            }
        }
    }

    private void finishConfiguration(Session current) throws Exception {
        Map<ResourceKey<? extends Registry<?>>, RegistryDataLoader.NetworkedRegistryData> networked = new HashMap<>();
        for (Map.Entry<ResourceKey<? extends Registry<?>>, List<net.minecraft.core.RegistrySynchronization.PackedRegistryEntry>> entry
                : current.registryEntries.entrySet()) {
            networked.put(entry.getKey(), new RegistryDataLoader.NetworkedRegistryData(entry.getValue(),
                    current.registryTags.getOrDefault(entry.getKey(), TagNetworkSerialization.NetworkPayload.EMPTY)));
        }
        if (networked.isEmpty()) {
            throw new IOException("server completed configuration without synchronized registries");
        }
        if (current.id > 1) {
            // PaperRegistryAccess and component initializers are process-global and cannot be
            // initialized twice. Reuse them only when the target supplied identical data.
            if (this.sharedRegistryAccess == null
                    || !Objects.equals(this.sharedRegistryEntries, current.registryEntries)
                    || !Objects.equals(this.sharedRegistryTags, current.registryTags)) {
                throw new IOException("transferred registry data differs from the initial session");
            }
            current.registryAccess = this.sharedRegistryAccess;
        } else {
            List<HolderLookup.RegistryLookup<?>> staticRegistries = new ArrayList<>();
            RegistryLayer.STATIC_ACCESS.registries().forEach(entry -> staticRegistries.add(entry.value()));
            for (Map.Entry<ResourceKey<? extends Registry<?>>, TagNetworkSerialization.NetworkPayload> entry
                    : current.registryTags.entrySet()) {
                RegistryLayer.STATIC_ACCESS.lookup(entry.getKey())
                        .ifPresent(registry -> bindNetworkTags(registry, entry.getValue()));
            }
            RegistryAccess.Frozen loaded = RegistryDataLoader.load(networked, ResourceProvider.EMPTY, staticRegistries,
                    RegistryDataLoader.SYNCHRONIZED_REGISTRIES, Runnable::run).join();
            LayeredRegistryAccess<RegistryLayer> layered = RegistryLayer.createRegistryAccess()
                    .replaceFrom(RegistryLayer.WORLD, loaded);
            current.registryAccess = layered.compositeAccess();
            // Vanilla applies item components only after resources and tags are ready. The
            // composite context already contains static Blocks/Items and dynamic tags such as
            // damage_type:is_fire, so one initialization covers both holder sets.
            BuiltInRegistries.DATA_COMPONENT_INITIALIZERS.build(current.registryAccess)
                    .forEach(pending -> pending.apply());
            this.sharedRegistryAccess = current.registryAccess;
            this.sharedRegistryEntries = Map.copyOf(current.registryEntries);
            this.sharedRegistryTags = Map.copyOf(current.registryTags);
        }
        current.connection.setupInboundProtocol(GameProtocols.CLIENTBOUND_TEMPLATE.bind(
                RegistryFriendlyByteBuf.decorator(current.registryAccess)), current.gameListener);
        current.connection.send(ServerboundFinishConfigurationPacket.INSTANCE);
        current.configurationFinishedAtMs = System.currentTimeMillis();
        current.connection.setupOutboundProtocol(GameProtocols.SERVERBOUND_TEMPLATE.bind(
                RegistryFriendlyByteBuf.decorator(current.registryAccess), new GameProtocols.Context() {
                    @Override
                    public boolean hasInfiniteMaterials() {
                        return true;
                    }

                    @Override
                    public boolean canUseCommandBlocks() {
                        return false;
                    }
                }));
    }

    private static <T> void bindNetworkTags(Registry<T> registry, TagNetworkSerialization.NetworkPayload payload) {
        registry.prepareTagReload(payload.resolve(registry)).apply();
    }

    private void handleGame(Session current, String method, Object[] args) throws Exception {
        switch (method) {
            case "handleLogin" -> {
                ClientboundLoginPacket packet = (ClientboundLoginPacket) args[0];
                current.gameType = packet.commonPlayerSpawnInfo().gameType();
                current.dimension = packet.commonPlayerSpawnInfo().dimension();
                current.playLoginAtMs = System.currentTimeMillis();
                current.playLogin.countDown();
            }
            case "handleMovePlayer" -> {
                ClientboundPlayerPositionPacket packet = (ClientboundPlayerPositionPacket) args[0];
                boolean initialTeleport = current.initialTeleport.getCount() != 0L;
                if (!initialTeleport && !this.options.acceptDimensionChanges()) {
                    this.fail("server sent a position correction after the initial teleport (id=" + packet.id()
                            + "); the real client movement was not accepted", null);
                    return;
                }
                PositionMoveRotation absolute = PositionMoveRotation.calculateAbsolute(current.position, packet.change(), packet.relatives());
                current.position = absolute;
                current.connection.send(new ServerboundAcceptTeleportationPacket(packet.id(), absolute.position().x,
                        absolute.position().y, absolute.position().z, absolute.yRot(), absolute.xRot()));
                if (initialTeleport) {
                    current.initialTeleportAtMs = System.currentTimeMillis();
                    current.initialTeleport.countDown();
                    // A new login may complete a saved-dimension respawn before the initial
                    // position packet; the READY marker already carries the final dimension.
                    current.respawnPending = false;
                    current.respawnAtMs = 0L;
                    current.respawnPreviousDimension = null;
                    return;
                }
                this.printTeleportMarkers(current, absolute);
            }
            case "handleRespawn" -> {
                ClientboundRespawnPacket packet = (ClientboundRespawnPacket) args[0];
                if (!this.options.acceptDimensionChanges()) {
                    return;
                }
                current.respawnPreviousDimension = current.dimension;
                current.dimension = packet.commonPlayerSpawnInfo().dimension();
                current.gameType = packet.commonPlayerSpawnInfo().gameType();
                current.respawnPending = true;
                current.respawnAtMs = System.currentTimeMillis();
            }
            case "handleKeepAlive" -> current.connection.send(new ServerboundKeepAlivePacket(
                    ((ClientboundKeepAlivePacket) args[0]).getId()));
            case "handlePing" -> current.connection.send(new ServerboundPongPacket(((ClientboundPingPacket) args[0]).getId()));
            case "handleChunkBatchFinished" -> current.connection.send(new ServerboundChunkBatchReceivedPacket(
                    Math.clamp((float) ((ClientboundChunkBatchFinishedPacket) args[0]).batchSize(), 1.0F, 64.0F)));
            case "handleBlockUpdate" -> this.checkBlockUpdate(current, (ClientboundBlockUpdatePacket) args[0]);
            case "handleChunkBlocksUpdate" -> ((ClientboundSectionBlocksUpdatePacket) args[0]).runUpdates((pos, state) -> {
                if (pos.equals(current.target)) {
                    this.checkTargetState(current, state.toString(), state.is(Blocks.GOLD_BLOCK));
                }
            });
            case "handleBundlePacket" -> {
                for (Packet<? super ClientGamePacketListener> packet : ((ClientboundBundlePacket) args[0]).subPackets()) {
                    packet.handle(current.gameListener);
                }
            }
            case "handleConfigurationStart" -> {
                current.connection.send(ServerboundConfigurationAcknowledgedPacket.INSTANCE);
                current.connection.setupOutboundProtocol(ConfigurationProtocols.SERVERBOUND);
                current.connection.setupInboundProtocol(ConfigurationProtocols.CLIENTBOUND, current.configurationListener);
            }
            case "handleTransfer" -> this.requestTransfer(current, (ClientboundTransferPacket) args[0]);
            case "handleDisconnect" -> {
                if (!this.markJoinFailure(current) && !this.isExpectedTransferDisconnect(current)) {
                    String reason = "server disconnected during PLAY: "
                            + ((ClientboundDisconnectPacket) args[0]).reason().getString();
                    if (!this.handleAutoReconnectDisconnect(current, "PLAY", true, reason)) {
                        this.fail(reason, null);
                    }
                }
            }
            default -> {
                // This client deliberately has no world or rendering model; unrelated packets are safe to ignore.
            }
        }
    }

    private void requestTransfer(Session current, ClientboundTransferPacket packet) throws IOException {
        TransferOptions transfer = this.options.transfer();
        if (transfer == null) {
            throw new IOException("server requested a transfer but no transfer-following option was supplied");
        }
        if (transfer.cycleMode() && current.cycle >= transfer.transferCycles()) {
            throw new IOException("server requested more than the configured " + transfer.transferCycles()
                    + " transfer cycles");
        }
        InetSocketAddress address = loopbackAddress(packet.host(), packet.port());
        if (!this.transferRequested.compareAndSet(false, true)) {
            throw new IOException("server requested more than one transfer in the same process");
        }
        current.expectedTransferDisconnect = true;
        this.print("LOOM_REAL_PLAYER TRANSFER_REQUEST name=" + this.options.name() + " uuid=" + this.uuid
                + " session=" + current.id + " host=" + packet.host() + " port=" + packet.port());
        this.events.offer(new TransferRequest(packet.host(), packet.port(), address, current.id, current.cycle + 1));
    }

    private static InetSocketAddress loopbackAddress(String host, int port) throws IOException {
        if (host.isEmpty() || host.chars().anyMatch(character -> Character.isWhitespace(character) || character == ',')) {
            throw new IOException("invalid transfer host " + host);
        }
        if (port < 1 || port > 65535) {
            throw new IOException("invalid transfer port " + port);
        }
        InetAddress address = InetAddress.getByName(host);
        if (!address.isLoopbackAddress()) {
            throw new IOException("real player client only supports loopback transfer targets, got " + address);
        }
        return new InetSocketAddress(address, port);
    }

    private boolean isExpectedTransferDisconnect(Session current) {
        return current.expectedTransferDisconnect;
    }

    private boolean markJoinFailure(Session current) {
        TransferOptions transfer = this.options.transfer();
        if (this.session != current || current.id != 2
                || (current.playLogin.getCount() != 0L && !current.joinFailed)
                || transfer == null || transfer.joinFailureRecovery() == null) {
            return false;
        }
        current.joinFailed = true;
        return true;
    }

    private void checkBlockUpdate(Session current, ClientboundBlockUpdatePacket packet) {
        if (packet.getPos().equals(current.target)) {
            this.checkTargetState(current, packet.getBlockState().toString(), packet.getBlockState().is(Blocks.GOLD_BLOCK));
        }
    }

    private void checkTargetState(Session current, String state, boolean goldBlock) {
        current.lastTargetState = state;
        if (goldBlock) {
            current.placed.countDown();
        }
    }

    private <T> T proxy(Class<T> listenerType, ConnectionProtocol protocol, Session current) {
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "toString" -> "LoomRealPlayerClient[" + protocol + "]";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException(method.toString());
                };
            }
            return switch (method.getName()) {
                case "flow" -> PacketFlow.CLIENTBOUND;
                case "protocol" -> protocol;
                case "isAcceptingMessages", "shouldHandleMessage" -> this.session == current
                        && current.connection != null && current.connection.isConnected();
                case "onDisconnect" -> {
                    DisconnectionDetails details = (DisconnectionDetails) args[0];
                    if (!this.disconnecting.get()) {
                        String reason = "connection closed during " + protocol + ": " + details.reason().getString();
                        if (this.markJoinFailure(current)) {
                            current.joinDisconnected.countDown();
                        } else if (!this.isExpectedTransferDisconnect(current)) {
                            if (!this.handleAutoReconnectDisconnect(current, protocol.name(), false, reason)) {
                                this.fail(reason, null);
                            }
                        }
                    }
                    yield null;
                }
                case "createDisconnectionInfo" -> new DisconnectionDetails((Component) args[0]);
                default -> {
                    if (method.isDefault()) {
                        yield InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    try {
                        this.dispatch(current, protocol, method, args == null ? new Object[0] : args);
                    } catch (Throwable throwable) {
                        this.fail("failed handling " + protocol + " " + method.getName(), throwable);
                    }
                    yield defaultValue(method);
                }
            };
        };
        return listenerType.cast(Proxy.newProxyInstance(this.getClass().getClassLoader(), new Class<?>[]{listenerType}, handler));
    }

    private void dispatch(Session current, ConnectionProtocol protocol, Method method, Object[] args) throws Exception {
        if (this.session != current) {
            return;
        }
        switch (protocol) {
            case LOGIN -> this.handleLogin(current, method.getName(), args);
            case CONFIGURATION -> this.handleConfiguration(current, method.getName(), args);
            case PLAY -> this.handleGame(current, method.getName(), args);
            default -> throw new IllegalStateException("unexpected listener protocol " + protocol);
        }
    }

    private static Object defaultValue(Method method) {
        Class<?> type = method.getReturnType();
        if (!type.isPrimitive() || type == void.class) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == char.class) {
            return '\0';
        }
        return 0;
    }

    private void await(Session current, CountDownLatch latch, Long deadline, long timeoutSeconds, String action) throws Exception {
        long effectiveDeadline = deadline == null ? System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds) : deadline;
        long pollMillis = this.options.autoReconnect() != null ? AUTO_POLL_MILLIS : 100L;
        while (System.nanoTime() < effectiveDeadline) {
            this.throwIfTargetChanged(current);
            if (!current.connection.isConnected()) {
                current.connection.handleDisconnection();
            }
            this.throwIfFailed();
            this.throwIfJoinFailed(current);
            this.throwIfAutoAborted(current);
            Object event = this.events.poll();
            if (event instanceof StdinRequest request && this.shouldAbortJoin(current, request.line())) {
                this.abortFailedJoin(current);
                throw new JoinFailureException();
            }
            if (event != null) this.events.offer(event);
            if (latch.await(pollMillis, TimeUnit.MILLISECONDS)) {
                this.throwIfFailed();
                this.throwIfJoinFailed(current);
                this.throwIfAutoAborted(current);
                return;
            }
        }
        String detail = action.equals("gold_block server block update") ? "; last target state=" + current.lastTargetState : "";
        if (deadline == null) {
            throw new IOException("timed out after " + timeoutSeconds + "s waiting for " + action + detail);
        }
        throw new IOException("timed out waiting for " + action + detail);
    }

    private void throwIfTargetChanged(Session current) throws IOException {
        AutoReconnectOptions auto = this.options.autoReconnect();
        if (auto == null || auto.targetFile() == null || current == null || current.joined
                || current.reconnectAttempt <= 0) {
            return;
        }
        ReconnectTarget target = readReconnectTarget(auto.targetFile());
        if (target != null && (!target.host().equals(current.host) || target.port() != current.port)) {
            throw new ReconnectTargetChangedException("reconnect target changed from " + current.host + ":"
                    + current.port + " to " + target.host() + ":" + target.port);
        }
    }

    private long remainingMillis(long deadline, String action) throws IOException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0L) {
            throw new IOException("timed out waiting for " + action);
        }
        return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    private void throwIfFailed() throws Exception {
        Throwable throwable = this.failure.get();
        if (throwable != null) {
            if (throwable instanceof Exception exception) {
                throw exception;
            }
            throw new IOException(diagnostic(throwable), throwable);
        }
    }

    private void fail(String message, Throwable cause) {
        Throwable error = cause == null ? new IOException(message) : new IOException(message + ": " + diagnostic(cause), cause);
        Session current = this.session;
        if (this.failure.compareAndSet(null, error) && current != null && current.connection != null && !this.disconnecting.get()) {
            current.connection.disconnect(Component.literal("Loom real player protocol failure"));
        }
    }

    private void throwIfJoinFailed(Session current) throws JoinFailureException {
        if (current.joinFailed) {
            throw new JoinFailureException();
        }
    }

    private static void requireClose(double actual, double expected, String label) throws IOException {
        if (!Double.isFinite(actual) || Math.abs(actual - expected) > 0.001D) {
            throw new IOException("unexpected " + label + ": expected " + expected + ", got " + actual);
        }
    }

    private void print(String line) {
        Bootstrap.STDOUT.println(line);
        Bootstrap.STDOUT.flush();
    }

    private void close() {
        this.disconnecting.set(true);
        Session current = this.session;
        if (current != null && current.connection != null && current.connection.isConnected()) {
            current.connection.disconnect(Component.literal("Loom real player client closing"));
        }
        this.closeEventLoopGroup();
    }

    private void closeEventLoopGroup() {
        if (this.eventLoopGroupHolder != null) {
            EventLoopGroup group = this.eventLoopGroupHolder.eventLoopGroup();
            group.shutdownGracefully(0L, 5L, TimeUnit.SECONDS).syncUninterruptibly();
            this.eventLoopGroupHolder = null;
        }
    }

    private static String diagnostic(Throwable throwable) {
        String message = throwable.getMessage();
        return throwable.getClass().getSimpleName() + (message == null ? "" : ": " + message).replace('\n', ' ').replace('\r', ' ');
    }

    private record Options(String host, int port, String name, double x, double y, double z,
                           int placeX, int placeY, int placeZ, TransferOptions transfer,
                           AutoReconnectOptions autoReconnect, boolean acceptDimensionChanges) {
        static Options parse(String[] args) {
            if (args.length < 9) {
                throw new IllegalArgumentException("usage: host port name x y z placeX placeY placeZ"
                        + " [--place-after-transfer X Y Z] [--expect-transfer-pos X Y Z]"
                        + " [--transfer-timeout SECONDS] [--require-transfer]"
                        + " [--pause-before-transfer] [--recovery-login]"
                        + " [--join-failure-recovery transfer|login]"
                        + " [--transfer-cycles N --cycle-spawn X Y Z ...] [--soak-crash-b]"
                        + " [--auto-reconnect [--reconnect-timeout SECONDS] [--reconnect-interval-ms MS]"
                        + " [--reconnect-attempt-timeout-ms MS] [--reconnect-connect-timeout-ms MS]"
                        + " [--reconnect-target-file FILE]"
                        + " [--reconnect-spawn X Y Z] [--reconnect-place X Y Z]]"
                        + " [--accept-dimension-changes]");
            }
            String name = args[2];
            if (name.isEmpty() || name.length() > 16 || !name.chars().allMatch(c ->
                    c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_')) {
                throw new IllegalArgumentException("invalid offline-mode player name: " + name);
            }
            double x = Double.parseDouble(args[3]);
            double y = Double.parseDouble(args[4]);
            double z = Double.parseDouble(args[5]);
            ExtraOptions extra = parseExtraOptions(args, x, y, z);
            Options result = new Options(args[0], Integer.parseInt(args[1]), name, x, y, z,
                    Integer.parseInt(args[6]), Integer.parseInt(args[7]), Integer.parseInt(args[8]),
                    extra.transfer(), extra.autoReconnect(), extra.acceptDimensionChanges());
            if (result.port < 1 || result.port > 65535 || !Double.isFinite(result.x)
                    || !Double.isFinite(result.y) || !Double.isFinite(result.z)) {
                throw new IllegalArgumentException("invalid port or non-finite expected spawn position");
            }
            return result;
        }

        private static ExtraOptions parseExtraOptions(String[] args, double x, double y, double z) {
            if (args.length == 9) {
                return new ExtraOptions(null, null, false);
            }
            double transferX = x;
            double transferY = y;
            double transferZ = z;
            Integer placeX = null;
            Integer placeY = null;
            Integer placeZ = null;
            long timeoutSeconds = 90L;
            boolean requireTransfer = false;
            boolean pauseBeforeTransfer = false;
            boolean recoveryLogin = false;
            boolean soakCrashB = false;
            boolean explicitTransferPosition = false;
            Integer transferCycles = null;
            List<CycleSpawn> cycleSpawns = new ArrayList<>();
            JoinFailureRecovery joinFailureRecovery = null;
            boolean hasTransferOption = false;
            boolean autoReconnect = false;
            boolean hasAutoReconnectOption = false;
            boolean acceptDimensionChanges = false;
            long reconnectTimeoutSeconds = 300L;
            long reconnectIntervalMillis = 250L;
            long reconnectAttemptTimeoutMillis = 5000L;
            long reconnectConnectTimeoutMillis = 1000L;
            Path reconnectTargetFile = null;
            ReconnectSpawn reconnectSpawn = null;
            BlockPos reconnectPlace = null;
            int index = 9;
            while (index < args.length) {
                String option = args[index++];
                switch (option) {
                    case "--place-after-transfer" -> {
                        hasTransferOption = true;
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--place-after-transfer requires X Y Z");
                        }
                        placeX = Integer.parseInt(args[index++]);
                        placeY = Integer.parseInt(args[index++]);
                        placeZ = Integer.parseInt(args[index++]);
                    }
                    case "--expect-transfer-pos" -> {
                        hasTransferOption = true;
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--expect-transfer-pos requires X Y Z");
                        }
                        transferX = Double.parseDouble(args[index++]);
                        transferY = Double.parseDouble(args[index++]);
                        transferZ = Double.parseDouble(args[index++]);
                        explicitTransferPosition = true;
                    }
                    case "--transfer-timeout" -> {
                        hasTransferOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--transfer-timeout requires SECONDS");
                        }
                        timeoutSeconds = Long.parseLong(args[index++]);
                    }
                    case "--require-transfer" -> {
                        hasTransferOption = true;
                        requireTransfer = true;
                    }
                    case "--pause-before-transfer" -> {
                        hasTransferOption = true;
                        pauseBeforeTransfer = true;
                    }
                    case "--recovery-login" -> {
                        hasTransferOption = true;
                        recoveryLogin = true;
                    }
                    case "--soak-crash-b" -> {
                        hasTransferOption = true;
                        soakCrashB = true;
                    }
                    case "--transfer-cycles" -> {
                        hasTransferOption = true;
                        if (transferCycles != null) {
                            throw new IllegalArgumentException("--transfer-cycles may only be supplied once");
                        }
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--transfer-cycles requires N");
                        }
                        transferCycles = Integer.parseInt(args[index++]);
                    }
                    case "--cycle-spawn" -> {
                        hasTransferOption = true;
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--cycle-spawn requires X Y Z");
                        }
                        cycleSpawns.add(new CycleSpawn(Double.parseDouble(args[index++]),
                                Double.parseDouble(args[index++]), Double.parseDouble(args[index++])));
                    }
                    case "--join-failure-recovery" -> {
                        hasTransferOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--join-failure-recovery requires transfer or login");
                        }
                        joinFailureRecovery = JoinFailureRecovery.parse(args[index++]);
                    }
                    case "--auto-reconnect" -> {
                        autoReconnect = true;
                        hasAutoReconnectOption = true;
                    }
                    case "--reconnect-timeout" -> {
                        hasAutoReconnectOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--reconnect-timeout requires SECONDS");
                        }
                        reconnectTimeoutSeconds = Long.parseLong(args[index++]);
                    }
                    case "--reconnect-interval-ms" -> {
                        hasAutoReconnectOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--reconnect-interval-ms requires MS");
                        }
                        reconnectIntervalMillis = Long.parseLong(args[index++]);
                    }
                    case "--reconnect-attempt-timeout-ms" -> {
                        hasAutoReconnectOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--reconnect-attempt-timeout-ms requires MS");
                        }
                        reconnectAttemptTimeoutMillis = Long.parseLong(args[index++]);
                    }
                    case "--reconnect-connect-timeout-ms" -> {
                        hasAutoReconnectOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--reconnect-connect-timeout-ms requires MS");
                        }
                        reconnectConnectTimeoutMillis = Long.parseLong(args[index++]);
                    }
                    case "--reconnect-target-file" -> {
                        hasAutoReconnectOption = true;
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--reconnect-target-file requires FILE");
                        }
                        String path = args[index++];
                        if (path.isEmpty()) {
                            throw new IllegalArgumentException("--reconnect-target-file requires FILE");
                        }
                        reconnectTargetFile = Path.of(path);
                    }
                    case "--reconnect-spawn" -> {
                        hasAutoReconnectOption = true;
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--reconnect-spawn requires X Y Z");
                        }
                        double sx = Double.parseDouble(args[index++]);
                        double sy = Double.parseDouble(args[index++]);
                        double sz = Double.parseDouble(args[index++]);
                        if (!Double.isFinite(sx) || !Double.isFinite(sy) || !Double.isFinite(sz)) {
                            throw new IllegalArgumentException("--reconnect-spawn requires finite X Y Z coordinates");
                        }
                        reconnectSpawn = new ReconnectSpawn(sx, sy, sz);
                    }
                    case "--reconnect-place" -> {
                        hasAutoReconnectOption = true;
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--reconnect-place requires X Y Z");
                        }
                        reconnectPlace = new BlockPos(Integer.parseInt(args[index++]),
                                Integer.parseInt(args[index++]), Integer.parseInt(args[index++]));
                    }
                    case "--accept-dimension-changes" -> acceptDimensionChanges = true;
                    default -> throw new IllegalArgumentException("unknown option: " + option);
                }
            }
            if (autoReconnect && hasTransferOption) {
                throw new IllegalArgumentException("--auto-reconnect cannot be combined with transfer options");
            }
            if (hasAutoReconnectOption && !autoReconnect) {
                throw new IllegalArgumentException("--reconnect-* options require --auto-reconnect");
            }
            if (recoveryLogin && joinFailureRecovery != null) {
                throw new IllegalArgumentException("--recovery-login and --join-failure-recovery are mutually exclusive");
            }
            if (transferCycles == null && !cycleSpawns.isEmpty()) {
                throw new IllegalArgumentException("--cycle-spawn requires --transfer-cycles N");
            }
            if (transferCycles != null) {
                if (transferCycles < 1 || transferCycles > 16) {
                    throw new IllegalArgumentException("--transfer-cycles must be within 1..16");
                }
                if (cycleSpawns.size() != transferCycles) {
                    throw new IllegalArgumentException("--transfer-cycles " + transferCycles + " requires exactly "
                            + transferCycles + " --cycle-spawn X Y Z options, got " + cycleSpawns.size());
                }
                if (explicitTransferPosition) {
                    throw new IllegalArgumentException("--expect-transfer-pos cannot be combined with --transfer-cycles");
                }
                if (recoveryLogin && !soakCrashB) {
                    throw new IllegalArgumentException("--recovery-login requires --soak-crash-b with --transfer-cycles");
                }
                if (cycleSpawns.stream().anyMatch(spawn -> !Double.isFinite(spawn.x())
                        || !Double.isFinite(spawn.y()) || !Double.isFinite(spawn.z()))) {
                    throw new IllegalArgumentException("--cycle-spawn requires finite X Y Z coordinates");
                }
            }
            if (soakCrashB && (transferCycles == null || !recoveryLogin)) {
                throw new IllegalArgumentException("--soak-crash-b requires --transfer-cycles N and --recovery-login");
            }
            if (!Double.isFinite(transferX) || !Double.isFinite(transferY) || !Double.isFinite(transferZ)
                    || timeoutSeconds <= 0L || timeoutSeconds > MAX_TRANSFER_TIMEOUT_SECONDS) {
                throw new IllegalArgumentException("invalid transfer position or timeout outside 1.."
                        + MAX_TRANSFER_TIMEOUT_SECONDS + " seconds");
            }
            if (reconnectTimeoutSeconds <= 0L || reconnectTimeoutSeconds > 3600L) {
                throw new IllegalArgumentException("--reconnect-timeout must be within 1..3600 seconds");
            }
            if (reconnectIntervalMillis < 10L || reconnectIntervalMillis > 60000L) {
                throw new IllegalArgumentException("--reconnect-interval-ms must be within 10..60000 milliseconds");
            }
            if (reconnectAttemptTimeoutMillis < 100L || reconnectAttemptTimeoutMillis > 60000L) {
                throw new IllegalArgumentException("--reconnect-attempt-timeout-ms must be within 100..60000 milliseconds");
            }
            if (reconnectConnectTimeoutMillis < 50L || reconnectConnectTimeoutMillis > 60000L) {
                throw new IllegalArgumentException("--reconnect-connect-timeout-ms must be within 50..60000 milliseconds");
            }
            TransferOptions transfer = hasTransferOption
                    ? new TransferOptions(transferX, transferY, transferZ, placeX, placeY, placeZ,
                            requireTransfer, timeoutSeconds, pauseBeforeTransfer, recoveryLogin, joinFailureRecovery,
                            List.copyOf(cycleSpawns), soakCrashB)
                    : null;
            AutoReconnectOptions auto = autoReconnect
                    ? new AutoReconnectOptions(reconnectTimeoutSeconds, reconnectIntervalMillis,
                            reconnectAttemptTimeoutMillis, reconnectConnectTimeoutMillis, reconnectTargetFile,
                            reconnectSpawn, reconnectPlace)
                    : null;
            return new ExtraOptions(transfer, auto, acceptDimensionChanges);
        }
    }

    private record ExtraOptions(TransferOptions transfer, AutoReconnectOptions autoReconnect,
                                boolean acceptDimensionChanges) {
    }

    private record AutoReconnectOptions(long timeoutSeconds, long intervalMillis, long attemptTimeoutMillis,
                                        long connectTimeoutMillis, Path targetFile, ReconnectSpawn reconnectSpawn,
                                        BlockPos reconnectPlace) {
        boolean hasExpectedSpawn() {
            return this.reconnectSpawn != null;
        }

        boolean placeOnReconnect() {
            return this.reconnectPlace != null;
        }
    }

    private record ReconnectSpawn(double x, double y, double z) {
    }

    private record ReconnectTarget(String host, int port) {
    }

    private record TransferOptions(double x, double y, double z, Integer placeX, Integer placeY, Integer placeZ,
                                   boolean requireTransfer, long timeoutSeconds, boolean pauseBeforeTransfer,
                                   boolean recoveryLogin, JoinFailureRecovery joinFailureRecovery,
                                   List<CycleSpawn> cycleSpawns, boolean soakCrashB) {
        boolean placeAfterTransfer() {
            return this.placeX != null;
        }

        boolean cycleMode() {
            return !this.cycleSpawns.isEmpty();
        }

        int transferCycles() {
            return this.cycleSpawns.size();
        }

        boolean transferIntent(int cycle) {
            return !this.recoveryLogin || (this.cycleMode() && (!this.soakCrashB || cycle % 2 == 0));
        }
    }

    private record CycleSpawn(double x, double y, double z) {
    }

    private enum JoinFailureRecovery {
        TRANSFER("transfer", "retained"),
        LOGIN("login", "none");

        private final String retry;
        private final String restore;

        JoinFailureRecovery(String retry, String restore) {
            this.retry = retry;
            this.restore = restore;
        }

        private boolean transferIntent() {
            return this == TRANSFER;
        }

        private SessionPlan plan(Session previous) {
            return this.transferIntent() ? previous.plan : SessionPlan.afterJoinFailureLogin(previous);
        }

        private static JoinFailureRecovery parse(String value) {
            return switch (value) {
                case "transfer" -> TRANSFER;
                case "login" -> LOGIN;
                default -> throw new IllegalArgumentException(
                        "--join-failure-recovery requires transfer or login, got " + value);
            };
        }
    }

    private record SessionPlan(double x, double y, double z, BlockPos target, boolean place, boolean expectSpawn) {
        static SessionPlan initial(Options options) {
            return new SessionPlan(options.x(), options.y(), options.z(),
                    new BlockPos(options.placeX(), options.placeY(), options.placeZ()), true, true);
        }

        static SessionPlan afterTransfer(Options options, TransferOptions transfer) {
            return afterTransfer(options, transfer, 1);
        }

        static SessionPlan afterTransfer(Options options, TransferOptions transfer, int cycle) {
            CycleSpawn spawn = transfer.cycleMode() ? transfer.cycleSpawns().get(cycle - 1)
                    : new CycleSpawn(transfer.x(), transfer.y(), transfer.z());
            BlockPos target = transfer.placeAfterTransfer()
                    ? new BlockPos(transfer.placeX(), transfer.placeY(), transfer.placeZ())
                    : new BlockPos(options.placeX(), options.placeY(), options.placeZ());
            return new SessionPlan(spawn.x(), spawn.y(), spawn.z(), target,
                    transfer.placeAfterTransfer() && cycle == 1, true);
        }

        static SessionPlan afterRecoveryReconnect(TransferOptions transfer, Session previous) {
            double x = transfer.placeAfterTransfer() ? transfer.placeX() - 0.5D : transfer.x();
            double z = transfer.placeAfterTransfer() ? transfer.placeZ() - 0.5D : transfer.z();
            if (transfer.cycleMode()) {
                x = transfer.placeAfterTransfer() ? x : previous.plan.x();
                z = transfer.placeAfterTransfer() ? z : previous.plan.z();
            }
            return new SessionPlan(x, previous.plan.y(), z, previous.target, false, true);
        }

        static SessionPlan afterJoinFailureLogin(Session previous) {
            // The first target's live spawn is authoritative after ADMIT_FAILED.
            // Do not turn a client-local planned movement into a position replay.
            return new SessionPlan(previous.plan.x(), previous.plan.y(), previous.plan.z(), previous.target, false, true);
        }

        static SessionPlan afterAutoReconnect(AutoReconnectOptions auto, Session previous) {
            BlockPos target = auto.reconnectPlace() != null ? auto.reconnectPlace() : previous.target;
            boolean place = auto.reconnectPlace() != null;
            if (auto.reconnectSpawn() != null) {
                ReconnectSpawn spawn = auto.reconnectSpawn();
                return new SessionPlan(spawn.x(), spawn.y(), spawn.z(), target, place, true);
            }
            return new SessionPlan(0.0D, 0.0D, 0.0D, target, place, false);
        }
    }

    private record TransferRequest(String host, int port, InetSocketAddress address, int sourceSession, int cycle) {
    }

    private record StdinRequest(String line) {
    }

    private static final class JoinFailureException extends Exception {
    }

    private static final class AutoReconnectAbortException extends Exception {
        private final String protocol;
        private final boolean kickedByServer;

        private AutoReconnectAbortException(String protocol, boolean kickedByServer, String detail) {
            super(detail);
            this.protocol = protocol;
            this.kickedByServer = kickedByServer;
        }
    }

    private static final class ReconnectTargetChangedException extends IOException {
        private ReconnectTargetChangedException(String message) {
            super(message);
        }
    }

    private static final class Session {
        private final int id;
        private final int cycle;
        private final SessionPlan plan;
        private final BlockPos target;
        private final String host;
        private final int port;
        private final InetSocketAddress address;
        private final CountDownLatch playLogin = new CountDownLatch(1);
        private final CountDownLatch initialTeleport = new CountDownLatch(1);
        private final CountDownLatch placed = new CountDownLatch(1);
        private final CountDownLatch joinDisconnected = new CountDownLatch(1);
        private final Map<ResourceKey<? extends Registry<?>>, List<net.minecraft.core.RegistrySynchronization.PackedRegistryEntry>> registryEntries = new HashMap<>();
        private final Map<ResourceKey<? extends Registry<?>>, TagNetworkSerialization.NetworkPayload> registryTags = new HashMap<>();
        private volatile PositionMoveRotation position = new PositionMoveRotation(Vec3.ZERO, Vec3.ZERO, 0.0F, 0.0F);
        private volatile RegistryAccess registryAccess;
        private volatile GameType gameType;
        private volatile String lastTargetState = "no block update received";
        private volatile boolean joinFailed;
        private volatile boolean expectedTransferDisconnect;
        private volatile boolean autoAbort;
        private volatile boolean autoAbortKicked;
        private volatile String autoAbortProtocol = "";
        private volatile String autoAbortDetail = "";
        private volatile boolean joined;
        private volatile int reconnectAttempt;
        private volatile long attemptStartedAtMs;
        private volatile long connectedAtMs;
        private volatile long loginFinishedAtMs;
        private volatile long configurationFinishedAtMs;
        private volatile long playLoginAtMs;
        private volatile long initialTeleportAtMs;
        private volatile ResourceKey<Level> dimension;
        private volatile ResourceKey<Level> respawnPreviousDimension;
        private volatile boolean respawnPending;
        private volatile long respawnAtMs;
        private Connection connection;
        private ClientLoginPacketListener loginListener;
        private ClientConfigurationPacketListener configurationListener;
        private ClientGamePacketListener gameListener;

        private Session(int id, SessionPlan plan, String host, int port, InetSocketAddress address) {
            this(id, plan, host, port, address, id > 1 ? 1 : 0);
        }

        private Session(int id, SessionPlan plan, String host, int port, InetSocketAddress address, int cycle) {
            this.id = id;
            this.cycle = cycle;
            this.plan = plan;
            this.target = plan.target();
            this.host = host;
            this.port = port;
            this.address = address;
        }
    }
}
