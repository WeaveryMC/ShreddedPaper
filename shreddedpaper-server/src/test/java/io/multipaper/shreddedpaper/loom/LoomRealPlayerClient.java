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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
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
    private static final long MAX_TRANSFER_TIMEOUT_SECONDS = 86400L;
    private static final int MAIN_HAND_MENU_SLOT = 36;

    private final Options options;
    private final UUID uuid;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean disconnecting = new AtomicBoolean();
    private final AtomicBoolean transferRequested = new AtomicBoolean();
    private final LinkedBlockingQueue<Object> events = new LinkedBlockingQueue<>();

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
            this.awaitStdinAndDisconnect();
        } else {
            this.awaitTransferAndStdin();
        }
    }

    private Session openSession(int id, SessionPlan plan, String host, int port, InetSocketAddress address,
                                int cycle, boolean transfer, Long deadline) throws Exception {
        Session created = new Session(id, plan, host, port, address, cycle);
        long connectTimeout = deadline == null ? 20L : this.remainingSeconds(deadline, "transfer connection");
        created.connection = this.connect(address, connectTimeout);
        created.loginListener = this.proxy(ClientLoginPacketListener.class, ConnectionProtocol.LOGIN, created);
        created.configurationListener = this.proxy(ClientConfigurationPacketListener.class, ConnectionProtocol.CONFIGURATION, created);
        created.gameListener = this.proxy(ClientGamePacketListener.class, ConnectionProtocol.PLAY, created);
        this.session = created;
        if (transfer) {
            created.connection.initiateServerboundPlayConnection(host, port, LoginProtocols.SERVERBOUND,
                    LoginProtocols.CLIENTBOUND, created.loginListener, true);
        } else {
            created.connection.initiateServerboundPlayConnection(host, port, created.loginListener);
        }
        created.connection.send(new ServerboundHelloPacket(this.options.name(), this.uuid));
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
        this.await(current, current.playLogin, deadline, CONNECT_TIMEOUT_SECONDS, "PLAY login");
        TransferOptions transfer = this.options.transfer();
        boolean cycleLogging = current.id > 1 && transfer != null && transfer.cycleMode();
        if (current.id > 1 && !cycleLogging) {
            this.print("LOOM_REAL_PLAYER RECONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id);
        }
        this.await(current, current.initialTeleport, deadline, CONNECT_TIMEOUT_SECONDS, "initial teleport");
        current.connection.send(new ServerboundPlayerLoadedPacket());
        PositionMoveRotation spawn = current.position;
        this.requireClose(spawn.position().x, current.plan.x(), "spawn x");
        this.requireClose(spawn.position().y, current.plan.y(), "spawn y");
        this.requireClose(spawn.position().z, current.plan.z(), "spawn z");
        if (current.gameType != GameType.CREATIVE) {
            throw new IOException("expected creative mode for real inventory placement, got " + current.gameType);
        }
        if (current.id == 1) {
            this.print("LOOM_REAL_PLAYER READY name=" + this.options.name() + " uuid=" + this.uuid);
        } else {
            this.throwIfJoinFailed(current);
            String cycle = cycleLogging ? " cycle=" + current.cycle : "";
            if (cycleLogging) {
                this.print("LOOM_REAL_PLAYER RECONNECTED name=" + this.options.name() + " uuid=" + this.uuid
                        + " session=" + current.id + cycle + " x=" + spawn.position().x + " y=" + spawn.position().y
                        + " z=" + spawn.position().z);
            }
            this.print("LOOM_REAL_PLAYER TRANSFERRED_READY name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + cycle + " x=" + spawn.position().x + " y=" + spawn.position().y
                    + " z=" + spawn.position().z);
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
        this.await(current, current.placed, null, ACTION_TIMEOUT_SECONDS, "gold_block server block update");
        this.throwIfJoinFailed(current);
        if (current.id == 1) {
            this.print("LOOM_REAL_PLAYER PLACED name=" + this.options.name() + " x=" + current.target.getX()
                    + " y=" + current.target.getY() + " z=" + current.target.getZ());
        } else {
            this.print("LOOM_REAL_PLAYER TRANSFERRED_PLACED name=" + this.options.name() + " uuid=" + this.uuid
                    + " session=" + current.id + " x=" + current.target.getX() + " y=" + current.target.getY()
                    + " z=" + current.target.getZ());
        }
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
        return this.connect(address, 20L);
    }

    private Connection connect(InetSocketAddress address, long timeoutSeconds) throws Exception {
        CompletableFuture<Connection> attempt = CompletableFuture.supplyAsync(
                () -> Connection.connectToServer(address, this.eventLoopGroupHolder, null), runnable -> {
                    Thread thread = new Thread(runnable, "loom-real-player-connect");
                    thread.setDaemon(true);
                    thread.start();
                });
        try {
            return attempt.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException exception) {
            throw new IOException("timed out after " + timeoutSeconds + "s connecting to loopback " + address, exception);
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
        double destinationY = current.plan.y();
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
            }
            case "handleHello" -> {
                ClientboundHelloPacket hello = (ClientboundHelloPacket) args[0];
                throw new IllegalStateException("offline-mode client received encryption/authentication request; authenticate="
                        + hello.shouldAuthenticate());
            }
            case "handleDisconnect" -> {
                if (!this.isExpectedTransferDisconnect(current)) {
                    this.fail("server disconnected during LOGIN: "
                            + ((ClientboundLoginDisconnectPacket) args[0]).reason().getString(), null);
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
                    this.fail("server disconnected during CONFIGURATION: "
                            + ((ClientboundDisconnectPacket) args[0]).reason().getString(), null);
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
                current.playLogin.countDown();
            }
            case "handleMovePlayer" -> {
                ClientboundPlayerPositionPacket packet = (ClientboundPlayerPositionPacket) args[0];
                if (current.initialTeleport.getCount() == 0L) {
                    this.fail("server sent a position correction after the initial teleport (id=" + packet.id()
                            + "); the real client movement was not accepted", null);
                    return;
                }
                PositionMoveRotation absolute = PositionMoveRotation.calculateAbsolute(current.position, packet.change(), packet.relatives());
                current.position = absolute;
                current.connection.send(new ServerboundAcceptTeleportationPacket(packet.id(), absolute.position().x,
                        absolute.position().y, absolute.position().z, absolute.yRot(), absolute.xRot()));
                current.initialTeleport.countDown();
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
                    this.fail("server disconnected during PLAY: "
                            + ((ClientboundDisconnectPacket) args[0]).reason().getString(), null);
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
                        if (this.markJoinFailure(current)) {
                            current.joinDisconnected.countDown();
                        } else if (!this.isExpectedTransferDisconnect(current)) {
                            this.fail("connection closed during " + protocol + ": " + details.reason().getString(), null);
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
        while (System.nanoTime() < effectiveDeadline) {
            if (!current.connection.isConnected()) {
                current.connection.handleDisconnection();
            }
            this.throwIfFailed();
            this.throwIfJoinFailed(current);
            Object event = this.events.poll();
            if (event instanceof StdinRequest request && this.shouldAbortJoin(current, request.line())) {
                this.abortFailedJoin(current);
                throw new JoinFailureException();
            }
            if (event != null) this.events.offer(event);
            if (latch.await(100L, TimeUnit.MILLISECONDS)) {
                this.throwIfFailed();
                this.throwIfJoinFailed(current);
                return;
            }
        }
        String detail = action.equals("gold_block server block update") ? "; last target state=" + current.lastTargetState : "";
        if (deadline == null) {
            throw new IOException("timed out after " + timeoutSeconds + "s waiting for " + action + detail);
        }
        throw new IOException("timed out waiting for " + action + detail);
    }

    private long remainingSeconds(long deadline, String action) throws IOException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0L) {
            throw new IOException("timed out waiting for " + action);
        }
        return Math.max(1L, TimeUnit.NANOSECONDS.toSeconds(remaining) + 1L);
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
        if (current != null && current.connection != null) {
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
                           int placeX, int placeY, int placeZ, TransferOptions transfer) {
        static Options parse(String[] args) {
            if (args.length < 9) {
                throw new IllegalArgumentException("usage: host port name x y z placeX placeY placeZ"
                        + " [--place-after-transfer X Y Z] [--expect-transfer-pos X Y Z]"
                        + " [--transfer-timeout SECONDS] [--require-transfer]"
                        + " [--pause-before-transfer] [--recovery-login]"
                        + " [--join-failure-recovery transfer|login]"
                        + " [--transfer-cycles N --cycle-spawn X Y Z ...] [--soak-crash-b]");
            }
            String name = args[2];
            if (name.isEmpty() || name.length() > 16 || !name.chars().allMatch(c ->
                    c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_')) {
                throw new IllegalArgumentException("invalid offline-mode player name: " + name);
            }
            double x = Double.parseDouble(args[3]);
            double y = Double.parseDouble(args[4]);
            double z = Double.parseDouble(args[5]);
            Options result = new Options(args[0], Integer.parseInt(args[1]), name, x, y, z,
                    Integer.parseInt(args[6]), Integer.parseInt(args[7]), Integer.parseInt(args[8]),
                    parseTransferOptions(args, x, y, z));
            if (result.port < 1 || result.port > 65535 || !Double.isFinite(result.x)
                    || !Double.isFinite(result.y) || !Double.isFinite(result.z)) {
                throw new IllegalArgumentException("invalid port or non-finite expected spawn position");
            }
            return result;
        }

        private static TransferOptions parseTransferOptions(String[] args, double x, double y, double z) {
            if (args.length == 9) {
                return null;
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
            int index = 9;
            while (index < args.length) {
                String option = args[index++];
                switch (option) {
                    case "--place-after-transfer" -> {
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--place-after-transfer requires X Y Z");
                        }
                        placeX = Integer.parseInt(args[index++]);
                        placeY = Integer.parseInt(args[index++]);
                        placeZ = Integer.parseInt(args[index++]);
                    }
                    case "--expect-transfer-pos" -> {
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--expect-transfer-pos requires X Y Z");
                        }
                        transferX = Double.parseDouble(args[index++]);
                        transferY = Double.parseDouble(args[index++]);
                        transferZ = Double.parseDouble(args[index++]);
                        explicitTransferPosition = true;
                    }
                    case "--transfer-timeout" -> {
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--transfer-timeout requires SECONDS");
                        }
                        timeoutSeconds = Long.parseLong(args[index++]);
                    }
                    case "--require-transfer" -> requireTransfer = true;
                    case "--pause-before-transfer" -> pauseBeforeTransfer = true;
                    case "--recovery-login" -> recoveryLogin = true;
                    case "--soak-crash-b" -> soakCrashB = true;
                    case "--transfer-cycles" -> {
                        if (transferCycles != null) {
                            throw new IllegalArgumentException("--transfer-cycles may only be supplied once");
                        }
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--transfer-cycles requires N");
                        }
                        transferCycles = Integer.parseInt(args[index++]);
                    }
                    case "--cycle-spawn" -> {
                        if (index + 3 > args.length) {
                            throw new IllegalArgumentException("--cycle-spawn requires X Y Z");
                        }
                        cycleSpawns.add(new CycleSpawn(Double.parseDouble(args[index++]),
                                Double.parseDouble(args[index++]), Double.parseDouble(args[index++])));
                    }
                    case "--join-failure-recovery" -> {
                        if (index >= args.length) {
                            throw new IllegalArgumentException("--join-failure-recovery requires transfer or login");
                        }
                        joinFailureRecovery = JoinFailureRecovery.parse(args[index++]);
                    }
                    default -> throw new IllegalArgumentException("unknown transfer option: " + option);
                }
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
            return new TransferOptions(transferX, transferY, transferZ, placeX, placeY, placeZ,
                    requireTransfer, timeoutSeconds, pauseBeforeTransfer, recoveryLogin, joinFailureRecovery,
                    List.copyOf(cycleSpawns), soakCrashB);
        }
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

    private record SessionPlan(double x, double y, double z, BlockPos target, boolean place) {
        static SessionPlan initial(Options options) {
            return new SessionPlan(options.x(), options.y(), options.z(),
                    new BlockPos(options.placeX(), options.placeY(), options.placeZ()), true);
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
                    transfer.placeAfterTransfer() && cycle == 1);
        }

        static SessionPlan afterRecoveryReconnect(TransferOptions transfer, Session previous) {
            double x = transfer.placeAfterTransfer() ? transfer.placeX() - 0.5D : transfer.x();
            double z = transfer.placeAfterTransfer() ? transfer.placeZ() - 0.5D : transfer.z();
            if (transfer.cycleMode()) {
                x = transfer.placeAfterTransfer() ? x : previous.plan.x();
                z = transfer.placeAfterTransfer() ? z : previous.plan.z();
            }
            return new SessionPlan(x, previous.plan.y(), z, previous.target, false);
        }

        static SessionPlan afterJoinFailureLogin(Session previous) {
            // The first target's live spawn is authoritative after ADMIT_FAILED.
            // Do not turn a client-local planned movement into a position replay.
            return new SessionPlan(previous.plan.x(), previous.plan.y(), previous.plan.z(), previous.target, false);
        }
    }

    private record TransferRequest(String host, int port, InetSocketAddress address, int sourceSession, int cycle) {
    }

    private record StdinRequest(String line) {
    }

    private static final class JoinFailureException extends Exception {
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
