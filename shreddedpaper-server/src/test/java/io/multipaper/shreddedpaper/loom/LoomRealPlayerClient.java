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
    private static final int MAIN_HAND_MENU_SLOT = 36;

    private final Options options;
    private final UUID uuid;
    private final BlockPos target;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean disconnecting = new AtomicBoolean();
    private final CountDownLatch playLogin = new CountDownLatch(1);
    private final CountDownLatch initialTeleport = new CountDownLatch(1);
    private final CountDownLatch placed = new CountDownLatch(1);
    private final Map<ResourceKey<? extends Registry<?>>, List<net.minecraft.core.RegistrySynchronization.PackedRegistryEntry>> registryEntries = new HashMap<>();
    private final Map<ResourceKey<? extends Registry<?>>, TagNetworkSerialization.NetworkPayload> registryTags = new HashMap<>();

    private EventLoopGroupHolder eventLoopGroupHolder;
    private Connection connection;
    private ClientLoginPacketListener loginListener;
    private ClientConfigurationPacketListener configurationListener;
    private ClientGamePacketListener gameListener;
    private volatile PositionMoveRotation position = new PositionMoveRotation(Vec3.ZERO, Vec3.ZERO, 0.0F, 0.0F);
    private volatile RegistryAccess registryAccess;
    private volatile GameType gameType;
    private volatile String lastTargetState = "no block update received";

    private LoomRealPlayerClient(Options options) {
        this.options = options;
        this.uuid = UUIDUtil.createOfflinePlayerUUID(options.name());
        this.target = new BlockPos(options.placeX(), options.placeY(), options.placeZ());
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
        this.loginListener = this.proxy(ClientLoginPacketListener.class, ConnectionProtocol.LOGIN);
        this.configurationListener = this.proxy(ClientConfigurationPacketListener.class, ConnectionProtocol.CONFIGURATION);
        this.gameListener = this.proxy(ClientGamePacketListener.class, ConnectionProtocol.PLAY);
        this.connection = this.connect(socketAddress);
        this.connection.initiateServerboundPlayConnection(this.options.host(), this.options.port(), this.loginListener);
        this.connection.send(new ServerboundHelloPacket(this.options.name(), this.uuid));

        this.await(this.playLogin, CONNECT_TIMEOUT_SECONDS, "PLAY login");
        this.await(this.initialTeleport, CONNECT_TIMEOUT_SECONDS, "initial teleport");
        this.connection.send(new ServerboundPlayerLoadedPacket());
        PositionMoveRotation spawn = this.position;
        this.requireClose(spawn.position().x, this.options.x(), "spawn x");
        this.requireClose(spawn.position().y, this.options.y(), "spawn y");
        this.requireClose(spawn.position().z, this.options.z(), "spawn z");
        if (this.gameType != GameType.CREATIVE) {
            throw new IOException("expected creative mode for real inventory placement, got " + this.gameType);
        }
        this.print("LOOM_REAL_PLAYER READY name=" + this.options.name() + " uuid=" + this.uuid);

        this.moveNearTarget();
        this.connection.send(new ServerboundSetCreativeModeSlotPacket(MAIN_HAND_MENU_SLOT, new ItemStack(Blocks.GOLD_BLOCK)));
        BlockPos below = this.target.below();
        BlockHitResult hit = new BlockHitResult(
                new Vec3(this.target.getX() + 0.5D, this.target.getY(), this.target.getZ() + 0.5D),
                Direction.UP, below, false);
        this.connection.send(new ServerboundUseItemOnPacket(InteractionHand.MAIN_HAND, hit, 0));
        this.await(this.placed, ACTION_TIMEOUT_SECONDS, "gold_block server block update");
        this.print("LOOM_REAL_PLAYER PLACED name=" + this.options.name()
                + " x=" + this.target.getX() + " y=" + this.target.getY() + " z=" + this.target.getZ());

        this.awaitStdinAndDisconnect();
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
                    return this.registryAccess;
                }
                return Mockito.RETURNS_DEFAULTS.answer(invocation);
            }));
        }
    }

    private Connection connect(InetSocketAddress address) throws Exception {
        CompletableFuture<Connection> attempt = CompletableFuture.supplyAsync(
                () -> Connection.connectToServer(address, this.eventLoopGroupHolder, null), runnable -> {
                    Thread thread = new Thread(runnable, "loom-real-player-connect");
                    thread.setDaemon(true);
                    thread.start();
                });
        try {
            return attempt.get(20L, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException exception) {
            throw new IOException("timed out after 20s connecting to loopback " + address, exception);
        } catch (java.util.concurrent.ExecutionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof Exception nested) {
                throw nested;
            }
            throw exception;
        }
    }

    private void moveNearTarget() throws Exception {
        this.throwIfFailed();
        double destinationX = this.target.getX() - 0.5D;
        double destinationY = this.options.y();
        double destinationZ = this.target.getZ() - 0.5D;
        Vec3 lookFrom = new Vec3(destinationX, destinationY + 1.62D, destinationZ);
        Vec3 lookDelta = new Vec3(this.target.getX() + 0.5D, this.target.getY(), this.target.getZ() + 0.5D).subtract(lookFrom);
        float yaw = (float) (Math.atan2(-lookDelta.x, lookDelta.z) * 180.0D / Math.PI);
        float pitch = (float) (-Math.atan2(lookDelta.y, Math.sqrt(lookDelta.x * lookDelta.x + lookDelta.z * lookDelta.z)) * 180.0D / Math.PI);
        // Send exactly one position-bearing packet. Minecraft 26.3 rejects a second
        // one in the same player tick, even when a timer appears to space packets out.
        this.connection.send(new ServerboundMovePlayerPacket.PosRot(
                destinationX, destinationY, destinationZ, yaw, pitch, true, false));
        this.connection.send(ServerboundClientTickEndPacket.INSTANCE);
        this.position = new PositionMoveRotation(
                new Vec3(destinationX, destinationY, destinationZ), Vec3.ZERO, yaw, pitch);
    }

    private void awaitStdinAndDisconnect() throws Exception {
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
            if (!this.connection.isConnected()) {
                throw new IOException("connection closed before stdin disconnect request");
            }
            if (input.poll(250L, TimeUnit.MILLISECONDS) != null) {
                break;
            }
        }
        this.disconnecting.set(true);
        this.connection.disconnect(Component.literal("Loom real player client disconnect requested"));
        this.print("LOOM_REAL_PLAYER DISCONNECTED name=" + this.options.name());
        this.closeEventLoopGroup();
    }

    private void handleLogin(String method, Object[] args) {
        switch (method) {
            case "handleCompression" -> {
                int threshold = ((ClientboundLoginCompressionPacket) args[0]).getCompressionThreshold();
                this.connection.setupCompression(threshold, true);
            }
            case "handleLoginFinished" -> {
                ClientboundLoginFinishedPacket packet = (ClientboundLoginFinishedPacket) args[0];
                GameProfile profile = packet.gameProfile();
                if (!this.uuid.equals(profile.id()) || !this.options.name().equals(profile.name())) {
                    throw new IllegalStateException("server accepted unexpected profile " + profile);
                }
                this.connection.setupInboundProtocol(ConfigurationProtocols.CLIENTBOUND, this.configurationListener);
                this.connection.send(ServerboundLoginAcknowledgedPacket.INSTANCE);
                this.connection.setupOutboundProtocol(ConfigurationProtocols.SERVERBOUND);
            }
            case "handleHello" -> {
                ClientboundHelloPacket hello = (ClientboundHelloPacket) args[0];
                throw new IllegalStateException("offline-mode client received encryption/authentication request; authenticate="
                        + hello.shouldAuthenticate());
            }
            case "handleDisconnect" -> this.fail("server disconnected during LOGIN: "
                    + ((ClientboundLoginDisconnectPacket) args[0]).reason().getString(), null);
            default -> {
                // Other login queries are optional for an unmodded, offline-mode client.
            }
        }
    }

    private void handleConfiguration(String method, Object[] args) throws Exception {
        switch (method) {
            case "handleSelectKnownPacks" -> {
                ClientboundSelectKnownPacks packet = (ClientboundSelectKnownPacks) args[0];
                if (!packet.knownPacks().isEmpty()) {
                    this.registryEntries.clear();
                    this.registryTags.clear();
                }
                // No resource pack is installed in this minimal process. Advertise no known packs so
                // the server sends every synchronized registry with real contents.
                this.connection.send(new ServerboundSelectKnownPacks(List.of()));
            }
            case "handleRegistryData" -> {
                ClientboundRegistryDataPacket packet = (ClientboundRegistryDataPacket) args[0];
                this.registryEntries.put(packet.registry(), List.copyOf(packet.entries()));
            }
            case "handleUpdateTags" -> {
                ClientboundUpdateTagsPacket packet = (ClientboundUpdateTagsPacket) args[0];
                this.registryTags.putAll(packet.tags());
            }
            case "handleConfigurationFinished" -> this.finishConfiguration();
            case "handleKeepAlive" -> this.connection.send(new ServerboundKeepAlivePacket(
                    ((ClientboundKeepAlivePacket) args[0]).getId()));
            case "handlePing" -> this.connection.send(new ServerboundPongPacket(((ClientboundPingPacket) args[0]).getId()));
            case "handleDisconnect" -> this.fail("server disconnected during CONFIGURATION: "
                    + ((ClientboundDisconnectPacket) args[0]).reason().getString(), null);
            default -> {
                // Registry-independent feature flags and optional resource-pack messages need no action.
            }
        }
    }

    private void finishConfiguration() throws Exception {
        Map<ResourceKey<? extends Registry<?>>, RegistryDataLoader.NetworkedRegistryData> networked = new HashMap<>();
        for (Map.Entry<ResourceKey<? extends Registry<?>>, List<net.minecraft.core.RegistrySynchronization.PackedRegistryEntry>> entry
                : this.registryEntries.entrySet()) {
            networked.put(entry.getKey(), new RegistryDataLoader.NetworkedRegistryData(entry.getValue(),
                    this.registryTags.getOrDefault(entry.getKey(), TagNetworkSerialization.NetworkPayload.EMPTY)));
        }
        if (networked.isEmpty()) {
            throw new IOException("server completed configuration without synchronized registries");
        }
        List<HolderLookup.RegistryLookup<?>> staticRegistries = new ArrayList<>();
        RegistryLayer.STATIC_ACCESS.registries().forEach(entry -> staticRegistries.add(entry.value()));
        for (Map.Entry<ResourceKey<? extends Registry<?>>, TagNetworkSerialization.NetworkPayload> entry
                : this.registryTags.entrySet()) {
            RegistryLayer.STATIC_ACCESS.lookup(entry.getKey())
                    .ifPresent(registry -> bindNetworkTags(registry, entry.getValue()));
        }
        RegistryAccess.Frozen loaded = RegistryDataLoader.load(networked, ResourceProvider.EMPTY, staticRegistries,
                RegistryDataLoader.SYNCHRONIZED_REGISTRIES, Runnable::run).join();
        LayeredRegistryAccess<RegistryLayer> layered = RegistryLayer.createRegistryAccess()
                .replaceFrom(RegistryLayer.WORLD, loaded);
        this.registryAccess = layered.compositeAccess();
        // Vanilla applies item components only after resources and tags are ready. The
        // composite context already contains static Blocks/Items and dynamic tags such as
        // damage_type:is_fire, so one initialization covers both holder sets.
        BuiltInRegistries.DATA_COMPONENT_INITIALIZERS.build(this.registryAccess)
                .forEach(pending -> pending.apply());
        this.connection.setupInboundProtocol(GameProtocols.CLIENTBOUND_TEMPLATE.bind(
                RegistryFriendlyByteBuf.decorator(this.registryAccess)), this.gameListener);
        this.connection.send(ServerboundFinishConfigurationPacket.INSTANCE);
        this.connection.setupOutboundProtocol(GameProtocols.SERVERBOUND_TEMPLATE.bind(
                RegistryFriendlyByteBuf.decorator(this.registryAccess), new GameProtocols.Context() {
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

    private void handleGame(String method, Object[] args) {
        switch (method) {
            case "handleLogin" -> {
                ClientboundLoginPacket packet = (ClientboundLoginPacket) args[0];
                this.gameType = packet.commonPlayerSpawnInfo().gameType();
                this.playLogin.countDown();
            }
            case "handleMovePlayer" -> {
                ClientboundPlayerPositionPacket packet = (ClientboundPlayerPositionPacket) args[0];
                if (this.initialTeleport.getCount() == 0L) {
                    this.fail("server sent a position correction after the initial teleport (id=" + packet.id()
                            + "); the real client movement was not accepted", null);
                    return;
                }
                PositionMoveRotation absolute = PositionMoveRotation.calculateAbsolute(this.position, packet.change(), packet.relatives());
                this.position = absolute;
                this.connection.send(new ServerboundAcceptTeleportationPacket(packet.id(), absolute.position().x,
                        absolute.position().y, absolute.position().z, absolute.yRot(), absolute.xRot()));
                this.initialTeleport.countDown();
            }
            case "handleKeepAlive" -> this.connection.send(new ServerboundKeepAlivePacket(
                    ((ClientboundKeepAlivePacket) args[0]).getId()));
            case "handlePing" -> this.connection.send(new ServerboundPongPacket(((ClientboundPingPacket) args[0]).getId()));
            case "handleChunkBatchFinished" -> this.connection.send(new ServerboundChunkBatchReceivedPacket(
                    Math.clamp((float) ((ClientboundChunkBatchFinishedPacket) args[0]).batchSize(), 1.0F, 64.0F)));
            case "handleBlockUpdate" -> this.checkBlockUpdate((ClientboundBlockUpdatePacket) args[0]);
            case "handleChunkBlocksUpdate" -> ((ClientboundSectionBlocksUpdatePacket) args[0]).runUpdates((pos, state) -> {
                if (pos.equals(this.target)) {
                    this.checkTargetState(state.toString(), state.is(Blocks.GOLD_BLOCK));
                }
            });
            case "handleBundlePacket" -> {
                for (Packet<? super ClientGamePacketListener> packet : ((ClientboundBundlePacket) args[0]).subPackets()) {
                    packet.handle(this.gameListener);
                }
            }
            case "handleConfigurationStart" -> {
                this.connection.send(ServerboundConfigurationAcknowledgedPacket.INSTANCE);
                this.connection.setupOutboundProtocol(ConfigurationProtocols.SERVERBOUND);
                this.connection.setupInboundProtocol(ConfigurationProtocols.CLIENTBOUND, this.configurationListener);
            }
            case "handleDisconnect" -> this.fail("server disconnected during PLAY: "
                    + ((ClientboundDisconnectPacket) args[0]).reason().getString(), null);
            default -> {
                // This client deliberately has no world or rendering model; unrelated packets are safe to ignore.
            }
        }
    }

    private void checkBlockUpdate(ClientboundBlockUpdatePacket packet) {
        if (packet.getPos().equals(this.target)) {
            this.checkTargetState(packet.getBlockState().toString(), packet.getBlockState().is(Blocks.GOLD_BLOCK));
        }
    }

    private void checkTargetState(String state, boolean goldBlock) {
        this.lastTargetState = state;
        if (goldBlock) {
            this.placed.countDown();
        }
    }

    private <T> T proxy(Class<T> listenerType, ConnectionProtocol protocol) {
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
                case "isAcceptingMessages", "shouldHandleMessage" -> this.connection != null && this.connection.isConnected();
                case "onDisconnect" -> {
                    DisconnectionDetails details = (DisconnectionDetails) args[0];
                    if (!this.disconnecting.get()) {
                        this.fail("connection closed during " + protocol + ": " + details.reason().getString(), null);
                    }
                    yield null;
                }
                case "createDisconnectionInfo" -> new DisconnectionDetails((Component) args[0]);
                default -> {
                    if (method.isDefault()) {
                        yield InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    try {
                        this.dispatch(protocol, method, args == null ? new Object[0] : args);
                    } catch (Throwable throwable) {
                        this.fail("failed handling " + protocol + " " + method.getName(), throwable);
                    }
                    yield defaultValue(method);
                }
            };
        };
        return listenerType.cast(Proxy.newProxyInstance(this.getClass().getClassLoader(), new Class<?>[]{listenerType}, handler));
    }

    private void dispatch(ConnectionProtocol protocol, Method method, Object[] args) throws Exception {
        switch (protocol) {
            case LOGIN -> this.handleLogin(method.getName(), args);
            case CONFIGURATION -> this.handleConfiguration(method.getName(), args);
            case PLAY -> this.handleGame(method.getName(), args);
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

    private void await(CountDownLatch latch, long timeoutSeconds, String action) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            this.throwIfFailed();
            if (latch.await(100L, TimeUnit.MILLISECONDS)) {
                this.throwIfFailed();
                return;
            }
        }
        String detail = action.equals("gold_block server block update") ? "; last target state=" + this.lastTargetState : "";
        throw new IOException("timed out after " + timeoutSeconds + "s waiting for " + action + detail);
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
        if (this.failure.compareAndSet(null, error) && this.connection != null && !this.disconnecting.get()) {
            this.connection.disconnect(Component.literal("Loom real player protocol failure"));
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
        if (this.connection != null) {
            this.connection.disconnect(Component.literal("Loom real player client closing"));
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
                           int placeX, int placeY, int placeZ) {
        static Options parse(String[] args) {
            if (args.length != 9) {
                throw new IllegalArgumentException("usage: host port name x y z placeX placeY placeZ");
            }
            String name = args[2];
            if (name.isEmpty() || name.length() > 16 || !name.chars().allMatch(c ->
                    c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_')) {
                throw new IllegalArgumentException("invalid offline-mode player name: " + name);
            }
            Options result = new Options(args[0], Integer.parseInt(args[1]), name,
                    Double.parseDouble(args[3]), Double.parseDouble(args[4]), Double.parseDouble(args[5]),
                    Integer.parseInt(args[6]), Integer.parseInt(args[7]), Integer.parseInt(args[8]));
            if (result.port < 1 || result.port > 65535 || !Double.isFinite(result.x)
                    || !Double.isFinite(result.y) || !Double.isFinite(result.z)) {
                throw new IllegalArgumentException("invalid port or non-finite expected spawn position");
            }
            return result;
        }
    }
}
