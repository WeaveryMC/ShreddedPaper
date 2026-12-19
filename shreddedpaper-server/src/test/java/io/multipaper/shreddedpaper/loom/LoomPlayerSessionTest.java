package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.papermc.paper.configuration.GlobalConfiguration;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.PlayerSessionView;
import mc.weavery.loom.region.PrepareJoinResult;
import net.minecraft.core.UUIDUtil;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtIo;
import net.minecraft.network.Connection;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.common.ClientboundTransferPacket;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.server.network.ServerGamePacketListenerImpl;
import net.minecraft.server.players.PlayerList;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.PlayerDataStorage;
import net.minecraft.world.phys.Vec2;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Timeout(10)
final class LoomPlayerSessionTest {
    private static final UUID PLAYER = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
    private static final UUID OTHER_PLAYER = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
    private static final String TRANSFER = "0123456789abcdef0123456789abcdef";
    private static final String CHECKSUM = "a".repeat(64);
    private static final RegionId SOURCE_REGION = new RegionId("minecraft:overworld", 100, 100);
    private static final UUID SOURCE_WORLD = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final UUID TARGET_WORLD = UUID.fromString("99999999-8888-7777-6666-555555555555");

    @BeforeAll
    static void installConfiguration() throws ReflectiveOperationException {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
        if (GlobalConfiguration.get() == null) {
            GlobalConfiguration configuration = new GlobalConfiguration();
            configuration.misc = configuration.new Misc();
            Field instance = GlobalConfiguration.class.getDeclaredField("instance");
            instance.setAccessible(true);
            instance.set(null, configuration);
        }
        if (ShreddedPaperConfiguration.get() == null) {
            ShreddedPaperConfiguration configuration = new ShreddedPaperConfiguration();
            configuration.loom = configuration.new Loom();
            configuration.multithreading = configuration.new Multithreading();
            configuration.optimizations = configuration.new Optimizations();
            Field instance = ShreddedPaperConfiguration.class.getDeclaredField("instance");
            instance.setAccessible(true);
            instance.set(null, configuration);
        }
    }

    @BeforeEach
    void enableMigration() {
        ShreddedPaperConfiguration.get().loom.playerMigrationEnabled = true;
        ShreddedPaperConfiguration.get().optimizations.writePlayerSavesAsync = false;
    }

    @AfterEach
    void closeRuntime() {
        LoomPlayerSession.closeRuntime();
        LoomPlayerMigration.clearForTests();
        ShreddedPaperConfiguration.get().loom.playerMigrationEnabled = false;
        ShreddedPaperConfiguration.get().optimizations.writePlayerSavesAsync = true;
    }

    @Test
    void sessionChecksumCoversTheWholeEncodedSnapshot() throws Exception {
        byte[] encoded = LoomPlayerSnapshot.of(PLAYER, new byte[] {1, 2, 3}, null, null).encode();
        String expected = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(encoded));
        assertEquals(expected, LoomPlayerSession.checksum(encoded));
        assertEquals("LOOM_PLAYER_MIGRATION_SEALED player=" + PLAYER + " transferId=" + TRANSFER
                        + " epoch=2 target=node-b checksum=" + CHECKSUM,
                LoomPlayerSession.sealedRecord(PLAYER, TRANSFER, 2, "node-b", CHECKSUM));
    }

    @Test
    void experimentRegionsAllowBothDirectionsOnlyWhenOwned() throws Exception {
        Field instance = LoomRegionRuntime.class.getDeclaredField("instance");
        instance.setAccessible(true);
        LoomRegionRuntime runtime = mock(LoomRegionRuntime.class);
        instance.set(null, runtime);
        try {
            when(runtime.owns(any())).thenReturn(true);
            LoomPlayerSession.requireExperimentRegionOwnership(new RegionPos(100, 100), "source");
            LoomPlayerSession.requireExperimentRegionOwnership(new RegionPos(104, 100), "target");
            IllegalStateException unrelated = assertThrows(IllegalStateException.class,
                    () -> LoomPlayerSession.requireExperimentRegionOwnership(new RegionPos(101, 100), "target"));
            assertTrue(unrelated.getMessage().contains("100,100 or 104,100"));
            when(runtime.owns(new RegionPos(104, 100))).thenReturn(false);
            IllegalStateException unowned = assertThrows(IllegalStateException.class,
                    () -> LoomPlayerSession.requireExperimentRegionOwnership(new RegionPos(104, 100), "target"));
            assertTrue(unowned.getMessage().contains("not assigned to this node"));
        } finally {
            instance.set(null, null);
        }
    }

    @Test
    void startupRejectsAsyncPlayerSavesBeforeCreatingAClient() {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        config.enabled = true;
        config.playerMigrationEnabled = true;
        ShreddedPaperConfiguration.get().optimizations.writePlayerSavesAsync = true;
        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerSession.start(config));
        assertTrue(failure.getMessage().contains("writePlayerSavesAsync=false"));
        assertFalse(LoomPlayerSession.enabled());
        config.enabled = false;
    }

    @Test
    void ordinaryMissingSessionUsesAcquireAndPollDoesNotBlock() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.notFound = true;
        rpc.acquireResponse = pristine("node-b");
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, false);
        assertFalse(admission.context().transferred());
        assertEquals(LoomPlayerSession.JoinStatus.READY, admission.poll());
        assertEquals(1, rpc.acquires.get());
        assertEquals(1, rpc.queries.get());
    }

    @Test
    void transferIntentCannotAcquireANewPristineSession() {
        FakeRpc rpc = new FakeRpc();
        rpc.notFound = true;
        rpc.acquireResponse = pristine("node-b");
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, true);
        CompletionException failure = assertThrows(CompletionException.class, admission::context);
        assertTrue(failure.getCause().getMessage().contains("no player session"));
        assertEquals(0, rpc.acquires.get());
    }

    @Test
    void committedTargetRejectsOrdinaryLoginBeforeReadingOrRestoringFiles() {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.COMMITTED);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, false);
        CompletionException failure = assertThrows(CompletionException.class, admission::context);
        assertTrue(failure.getCause().getMessage().contains("real TRANSFER intent"));
        assertEquals(0, rpc.prepareJoins.get());
    }

    @Test
    void committedTransferIntentPassesIdentityGateButStillRequiresPreparedDestination() throws Exception {
        FakeRpc rpc = new FakeRpc();
        byte[] snapshot = LoomPlayerSnapshot.of(PLAYER, "data".getBytes(StandardCharsets.UTF_8), null, null).encode();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.COMMITTED, false, snapshot);
        rpc.queryResponse = metadata;
        rpc.joinResponse = new PrepareJoinResult(metadata, true, snapshot);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, true);
        CompletionException failure = assertThrows(CompletionException.class, admission::context);
        assertTrue(failure.getCause().getMessage().contains("prepare-target"));
        assertEquals(1, rpc.prepareJoins.get());
        assertEquals(List.of(true), rpc.prepareIntents);
        assertEquals(PLAYER, rpc.lastPreparePlayer);
        assertEquals(TRANSFER, rpc.lastPrepareTransfer);
        assertEquals(2, rpc.lastPrepareEpoch);
        assertEquals(metadata.snapshotChecksum(), rpc.lastPrepareChecksum);
    }

    @Test
    void completedTargetAllowsIdempotentOrdinaryReconnectWithoutRestore() {
        FakeRpc rpc = new FakeRpc();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.ACTIVE);
        rpc.queryResponse = metadata;
        rpc.joinResponse = new PrepareJoinResult(metadata, false, new byte[0]);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, false);
        LoomPlayerSession.JoinContext context = admission.context();
        assertTrue(context.transferred());
        assertFalse(context.recovery());
        assertNull(LoomPlayerSession.recoveryRecord(context, null));
        assertEquals(LoomPlayerSession.JoinStatus.READY, admission.poll());
        assertEquals(1, rpc.prepareJoins.get());
        assertEquals(List.of(false), rpc.prepareIntents);
    }

    @Test
    void sentCommittedOrdinaryLoginRestoresTheSameSnapshotAndCanRepeat(@TempDir Path temp) throws Exception {
        FakeRpc rpc = new FakeRpc();
        byte[] snapshot = sourceSnapshot().encode();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.COMMITTED, true, snapshot);
        rpc.queryResponse = metadata;
        rpc.joinResponse = new PrepareJoinResult(metadata, true, snapshot);
        LoomPlayerSession.Destination destination = LoomPlayerSession.restoreDestination(
                metadata, rpc.joinResponse, target(), null);
        cacheDestination(destination);
        install(rpc);
        MinecraftServer server = fileServer(temp);

        LoomPlayerSession.JoinAdmission first = LoomPlayerSession.beginJoin(server, PLAYER, false);
        LoomPlayerSession.JoinContext context = first.context();
        assertTrue(context.transferred());
        assertTrue(context.recovery());
        assertEquals("LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED player=" + PLAYER
                        + " transferId=" + TRANSFER + " epoch=2 checksum=" + metadata.snapshotChecksum()
                        + " resumed=true",
                LoomPlayerSession.recoveryRecord(context, null));
        assertNull(LoomPlayerSession.recoveryRecord(context, new IllegalStateException("JoinComplete failed")));
        assertArrayEquals(destination.mapped().playerData(), Files.readAllBytes(temp.resolve("players").resolve(PLAYER + ".dat")));
        LoomPlayerSession.cancelJoin(PLAYER, first);

        LoomPlayerSession.JoinAdmission retry = LoomPlayerSession.beginJoin(server, PLAYER, false);
        assertTrue(retry.context().recovery());
        assertEquals(2, rpc.prepareJoins.get());
        assertEquals(List.of(false, false), rpc.prepareIntents);
        assertArrayEquals(destination.mapped().stats(), Files.readAllBytes(temp.resolve("stats").resolve(PLAYER + ".json")));
        assertArrayEquals(destination.mapped().advancements(),
                Files.readAllBytes(temp.resolve("advancements").resolve(PLAYER + ".json")));
    }

    @Test
    void queryWithTheWrongPlayerIsRejectedBeforeAnyTransition() {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = new PlayerSessionView(1, OTHER_PLAYER, 1, "node-b", PlayerSessionView.State.ACTIVE,
                "", "", "", 0, "", 0, false);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, false);
        CompletionException failure = assertThrows(CompletionException.class, admission::context);
        assertTrue(failure.getCause().getMessage().contains("different player"));
        assertEquals(0, rpc.acquires.get());
        assertEquals(0, rpc.prepareJoins.get());
    }

    @Test
    void activeTargetTombstoneOwnedElsewhereAndOldSourceAreRejected() {
        FakeRpc activeElsewhere = new FakeRpc();
        activeElsewhere.queryResponse = session(PLAYER, "node-c", "node-a", "node-b",
                PlayerSessionView.State.ACTIVE, true, CHECKSUM, 128);
        install(activeElsewhere);
        LoomPlayerSession.JoinAdmission active = LoomPlayerSession.beginJoin(null, PLAYER, false);
        CompletionException activeFailure = assertThrows(CompletionException.class, active::context);
        assertTrue(activeFailure.getCause().getMessage().contains("ACTIVE on another node"));
        assertEquals(0, activeElsewhere.prepareJoins.get());
        LoomPlayerSession.closeRuntime();

        FakeRpc oldSource = new FakeRpc();
        oldSource.queryResponse = transferred(PlayerSessionView.State.ACTIVE, true);
        install(oldSource, "node-a");
        LoomPlayerSession.JoinAdmission source = LoomPlayerSession.beginJoin(null, PLAYER, false);
        CompletionException sourceFailure = assertThrows(CompletionException.class, source::context);
        assertTrue(sourceFailure.getCause().getMessage().contains("source tombstones are rejected"));
        assertEquals(0, oldSource.prepareJoins.get());
    }

    @Test
    void destinationCanBeRebuiltAfterRestartOnlyWithTheSameTargetAndSnapshot() throws Exception {
        byte[] snapshot = sourceSnapshot().encode();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.TARGET_READY, false, snapshot);
        PrepareJoinResult join = new PrepareJoinResult(metadata, true, snapshot);

        LoomPlayerSession.Destination original = LoomPlayerSession.restoreDestination(metadata, join, target(), null);
        LoomPlayerSession.Destination restarted = LoomPlayerSession.restoreDestination(metadata, join, target(), null);
        assertEquals(original.source(), restarted.source());
        assertEquals(original.mapped(), restarted.mapped());
        assertEquals(target(), restarted.target());
        assertEquals(TARGET_WORLD, restarted.target().worldId());
        assertEquals("region_104_100", restarted.target().bukkitWorldName());
        assertEquals("minecraft:overworld", restarted.target().dimensionId());
        assertSame(original, LoomPlayerSession.restoreDestination(metadata, join, target(), original));

        LoomPlayerDestination.TargetWorld changed = new LoomPlayerDestination.TargetWorld(TARGET_WORLD,
                "region_104_100", "minecraft:overworld", 1665.5, 70.0, 1600.5, 45.0F, -10.0F);
        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerSession.restoreDestination(metadata, join, changed, original));
        assertTrue(failure.getMessage().contains("cannot change"));
    }

    @Test
    void aLaterTransferToTheSameTargetReplacesThePreviousDestination() throws Exception {
        byte[] snapshot = sourceSnapshot().encode();
        PlayerSessionView firstMetadata = transferred(PlayerSessionView.State.COMMITTED, true, snapshot);
        PrepareJoinResult firstJoin = new PrepareJoinResult(firstMetadata, true, snapshot);
        LoomPlayerSession.Destination previous = LoomPlayerSession.restoreDestination(
                firstMetadata, firstJoin, target(), null);

        PlayerSessionView nextMetadata = new PlayerSessionView(1, PLAYER, 4, "node-b",
                PlayerSessionView.State.TARGET_READY, "node-a", "node-b",
                "fedcba9876543210fedcba9876543210", 3, firstMetadata.snapshotChecksum(), snapshot.length, false);
        PrepareJoinResult nextJoin = new PrepareJoinResult(nextMetadata, true, snapshot);
        LoomPlayerDestination.TargetWorld nextTarget = new LoomPlayerDestination.TargetWorld(TARGET_WORLD,
                "region_104_100", "minecraft:overworld", 1665.5, 70.0, 1600.5, 45.0F, -10.0F);
        LoomPlayerSession.Destination fresh = LoomPlayerSession.destinationFor(
                nextMetadata, nextJoin, nextTarget, previous);
        assertNotSame(previous, fresh);
        assertEquals(nextMetadata.transferId(), fresh.session().transferId());
        assertEquals(nextTarget, fresh.target());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerSession.destinationFor(firstMetadata, firstJoin, nextTarget, previous));
        assertTrue(failure.getMessage().contains("cannot change"));
    }

    @Test
    void prepareJoinCannotSubstituteAnotherTransferIdentity() throws Exception {
        byte[] snapshot = sourceSnapshot().encode();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.COMMITTED, true, snapshot);
        PlayerSessionView wrong = session(OTHER_PLAYER, "node-b", "node-a", "node-b",
                PlayerSessionView.State.COMMITTED, true, metadata.snapshotChecksum(), snapshot.length);
        PrepareJoinResult join = new PrepareJoinResult(wrong, true, snapshot);

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerSession.restoreDestination(metadata, join, target(), null));
        assertTrue(failure.getMessage().contains("transfer identity"));
    }

    @Test
    void sourceQueuesTransferBeforeLocalAndDurableMarkers() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.TARGET_READY);
        rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        install(rpc, "node-a");
        quiesceReady();

        LoomPlayerSession.commit(sourceServer(rpc), PLAYER, "127.0.0.1", 25565).join();

        assertEquals(List.of("send", "mark"), rpc.events);
        assertEquals(1, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertTrue(rpc.localSentAtMark);
        assertTrue(LoomPlayerMigration.isTransferSent(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
        assertEquals(PLAYER, rpc.lastMarkPlayer);
        assertEquals(TRANSFER, rpc.lastMarkTransfer);
        assertEquals(2, rpc.lastMarkEpoch);
        assertEquals(CHECKSUM, rpc.lastMarkChecksum);
    }

    @Test
    void failedDurableMarkStaysFrozenAndRetryDoesNotSendAgain() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.TARGET_READY);
        rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, false);
        install(rpc, "node-a");
        quiesceReady();
        MinecraftServer server = sourceServer(rpc);

        CompletionException failure = assertThrows(CompletionException.class,
                () -> LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join());
        assertTrue(failure.getCause().getMessage().contains("did not durably confirm"));
        assertTrue(LoomPlayerMigration.isTransferSent(PLAYER));
        assertTrue(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
        assertEquals(1, rpc.packets.get());

        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join();
        assertEquals(List.of("send", "mark", "mark"), rpc.events);
        assertEquals(1, rpc.packets.get());
        assertEquals(2, rpc.marks.get());
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void markFailureBeforePersistenceKeepsSourceSealedAndRetryDoesNotSendAgain() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.TARGET_READY);
        rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markFailure = new StatusRuntimeException(Status.UNAVAILABLE);
        install(rpc, "node-a");
        quiesceReady();
        MinecraftServer server = sourceServer(rpc);

        CompletionException failure = assertThrows(CompletionException.class,
                () -> LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join());
        assertEquals(Status.Code.UNAVAILABLE,
                ((StatusRuntimeException) failure.getCause()).getStatus().getCode());
        assertEquals(List.of("send", "mark"), rpc.events);
        assertEquals(1, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertTrue(rpc.localSentAtMark);
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertTrue(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertEquals(0, rpc.acquires.get());

        rpc.queryResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        rpc.markFailure = null;
        LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join();

        assertEquals(List.of("send", "mark", "mark"), rpc.events);
        assertEquals(1, rpc.packets.get());
        assertEquals(2, rpc.marks.get());
        assertEquals(0, rpc.acquires.get());
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void lostMarkResponseAfterPersistenceDoesNotRepeatPacketOrMark() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.TARGET_READY);
        rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markSideEffect = () -> {
            rpc.queryResponse = transferred(PlayerSessionView.State.COMMITTED, true);
            rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        };
        rpc.markFailure = new StatusRuntimeException(Status.UNAVAILABLE);
        install(rpc, "node-a");
        quiesceReady();
        MinecraftServer server = sourceServer(rpc);

        CompletionException failure = assertThrows(CompletionException.class,
                () -> LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join());
        assertEquals(Status.Code.UNAVAILABLE,
                ((StatusRuntimeException) failure.getCause()).getStatus().getCode());
        assertEquals(1, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertTrue(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));

        rpc.markFailure = null;
        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        LoomPlayerSession.commit(server, PLAYER, "localhost", 25565).join();

        assertEquals(List.of("send", "mark"), rpc.events);
        assertEquals(1, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertEquals(2, rpc.queries.get());
        assertEquals(0, rpc.acquires.get());
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void joinFailureBeforeActiveDisconnectsAndTransferRetryUsesRetainedSnapshot(@TempDir Path temp)
            throws Exception {
        FakeRpc rpc = new FakeRpc();
        LoomPlayerSession.Destination destination = cacheCommittedJoin(rpc);
        rpc.joinFailure = new StatusRuntimeException(Status.UNAVAILABLE);
        install(rpc);
        MinecraftServer server = fileServer(temp);
        LoomPlayerSession.JoinAdmission initial = LoomPlayerSession.beginJoin(server, PLAYER, true);
        assertTrue(initial.context().transferred());
        CountDownLatch disconnected = new CountDownLatch(1);
        Connection connection = mock(Connection.class);
        ServerPlayer player = joiningPlayer(rpc, connection, disconnected);

        LoomPlayerSession.joinComplete(server, player, connection);

        assertTrue(disconnected.await(5, TimeUnit.SECONDS));
        assertEquals(1, rpc.joinCompletes.get());
        assertEquals(1, rpc.prepareJoins.get());
        assertEquals(1, rpc.disconnectReasons.size());
        assertTrue(rpc.disconnectReasons.getFirst().contains("source fallback is disabled"));
        assertEquals(PlayerSessionView.State.COMMITTED, rpc.queryResponse.state());
        assertEquals(0, rpc.acquires.get());

        LoomPlayerSession.JoinAdmission retry = LoomPlayerSession.beginJoin(server, PLAYER, true);
        assertTrue(retry.context().transferred());
        assertFalse(retry.context().recovery());
        assertEquals(2, rpc.prepareJoins.get());
        assertEquals(List.of(true, true), rpc.prepareIntents);
        assertArrayEquals(destination.mapped().playerData(),
                Files.readAllBytes(temp.resolve("players").resolve(PLAYER + ".dat")));
        assertArrayEquals(destination.mapped().stats(),
                Files.readAllBytes(temp.resolve("stats").resolve(PLAYER + ".json")));
        assertArrayEquals(destination.mapped().advancements(),
                Files.readAllBytes(temp.resolve("advancements").resolve(PLAYER + ".json")));
        assertEquals(0, rpc.acquires.get());
        LoomPlayerSession.cancelJoin(PLAYER, retry);
    }

    @Test
    void lostJoinResponseAfterActiveDisconnectsButReconnectDoesNotReplaySnapshot(@TempDir Path temp)
            throws Exception {
        FakeRpc rpc = new FakeRpc();
        cacheCommittedJoin(rpc);
        rpc.joinSideEffect = () -> {
            PlayerSessionView committed = rpc.queryResponse;
            PlayerSessionView active = session(PLAYER, "node-b", "node-a", "node-b",
                    PlayerSessionView.State.ACTIVE, true, committed.snapshotChecksum(), committed.snapshotSize());
            rpc.queryResponse = active;
            rpc.joinResponse = new PrepareJoinResult(active, false, new byte[0]);
            rpc.joinCompleteResponse = active;
        };
        rpc.joinFailure = new StatusRuntimeException(Status.UNAVAILABLE);
        install(rpc);
        MinecraftServer server = fileServer(temp);
        LoomPlayerSession.JoinAdmission initial = LoomPlayerSession.beginJoin(server, PLAYER, true);
        assertTrue(initial.context().transferred());
        Files.writeString(temp.resolve("players").resolve(PLAYER + ".dat"), "live-player-data");
        Files.writeString(temp.resolve("stats").resolve(PLAYER + ".json"), "live-stats");
        Files.writeString(temp.resolve("advancements").resolve(PLAYER + ".json"), "live-advancements");
        CountDownLatch disconnected = new CountDownLatch(1);
        Connection firstConnection = mock(Connection.class);
        ServerPlayer firstPlayer = joiningPlayer(rpc, firstConnection, disconnected);

        LoomPlayerSession.joinComplete(server, firstPlayer, firstConnection);

        assertTrue(disconnected.await(5, TimeUnit.SECONDS));
        assertEquals(1, rpc.disconnectReasons.size());
        assertTrue(rpc.disconnectReasons.getFirst().contains("source fallback is disabled"));
        assertEquals(PlayerSessionView.State.ACTIVE, rpc.queryResponse.state());

        rpc.joinFailure = null;
        rpc.joinSideEffect = null;
        rpc.joinSuccess = new CountDownLatch(1);
        LoomPlayerSession.JoinAdmission reconnect = LoomPlayerSession.beginJoin(server, PLAYER, false);
        assertTrue(reconnect.context().transferred());
        assertFalse(reconnect.context().recovery());
        assertEquals(2, rpc.prepareJoins.get());
        assertEquals(List.of(true, false), rpc.prepareIntents);
        assertEquals("live-player-data", Files.readString(temp.resolve("players").resolve(PLAYER + ".dat")));
        assertEquals("live-stats", Files.readString(temp.resolve("stats").resolve(PLAYER + ".json")));
        assertEquals("live-advancements",
                Files.readString(temp.resolve("advancements").resolve(PLAYER + ".json")));

        CountDownLatch unexpectedDisconnect = new CountDownLatch(1);
        Connection reconnectConnection = mock(Connection.class);
        ServerPlayer reconnectPlayer = joiningPlayer(rpc, reconnectConnection, unexpectedDisconnect);
        LoomPlayerSession.joinComplete(server, reconnectPlayer, reconnectConnection);
        assertTrue(rpc.joinSuccess.await(5, TimeUnit.SECONDS));
        assertEquals(2, rpc.joinCompletes.get());
        assertEquals(2, rpc.prepareJoins.get());
        assertEquals(1, rpc.disconnectReasons.size());
        assertEquals(1, unexpectedDisconnect.getCount());
        assertEquals(0, rpc.acquires.get());
        assertEquals(PLAYER, rpc.lastJoinPlayer);
        assertEquals(TRANSFER, rpc.lastJoinTransfer);
        assertEquals(2, rpc.lastJoinEpoch);
        assertEquals(reconnect.context().session().snapshotChecksum(), rpc.lastJoinChecksum);
    }

    @Test
    void sentActiveSourceTombstoneIsIdempotentAndUnsentActiveIsNot() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.ACTIVE);
        install(rpc, "node-a");
        CompletionException unsent = assertThrows(CompletionException.class,
                () -> LoomPlayerSession.commit(mock(MinecraftServer.class), PLAYER, "localhost", 25565).join());
        assertTrue(unsent.getCause().getMessage().contains("transferSent=true"));

        PlayerSessionView active = transferred(PlayerSessionView.State.ACTIVE, true);
        rpc.queryResponse = active;
        rpc.commitResponse = active;
        quiesceReady();
        LoomPlayerSession.commit(sourceServer(rpc), PLAYER, "localhost", 25565).join();
        assertEquals(0, rpc.packets.get());
        assertEquals(0, rpc.marks.get());
        assertTrue(LoomPlayerMigration.isTransferSent(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void localTransferSentAllowsActiveUnsentAuthorityRetry() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.ACTIVE, false);
        rpc.commitResponse = transferred(PlayerSessionView.State.ACTIVE, false);
        rpc.markResponse = transferred(PlayerSessionView.State.ACTIVE, true);
        install(rpc, "node-a");
        quiesceReady();
        LoomPlayerMigration.markCommitted(PLAYER);
        LoomPlayerMigration.markTransferSent(PLAYER);
        LoomPlayerSession.commit(sourceServer(rpc), PLAYER, "127.0.0.1", 25565).join();
        assertEquals(0, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertEquals(List.of("mark"), rpc.events);
        assertTrue(LoomPlayerMigration.isTransferSent(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void sourceDisconnectAfterCommitRecoversWithoutTransferPacket() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = transferred(PlayerSessionView.State.TARGET_READY);
        rpc.commitResponse = transferred(PlayerSessionView.State.COMMITTED);
        rpc.markResponse = transferred(PlayerSessionView.State.COMMITTED, true);
        install(rpc, "node-a");
        quiesceReady();
        MinecraftServer server = sourceServer(rpc);
        rpc.commitSideEffect = () -> when(rpc.connection.isConnected()).thenReturn(false);
        List<String> messages = LoomPlayerSession.commit(server, PLAYER, "127.0.0.1", 25565).join();
        assertEquals(0, rpc.packets.get());
        assertEquals(1, rpc.marks.get());
        assertTrue(messages.get(1).contains("TRANSFER_RECOVERED"));
        assertTrue(messages.get(1).contains("undelivered=true"));
        assertTrue(LoomPlayerMigration.isTransferSent(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(SOURCE_REGION.world(), new RegionPos(100, 100)));
        assertEquals(List.of("mark"), rpc.events);
    }

    @Test
    void pendingJoinIsPollableAndSameUuidCannotStartASecondRestore() throws Exception {
        FakeRpc rpc = new FakeRpc();
        rpc.queryResponse = pristine("node-b");
        rpc.acquireResponse = pristine("node-b");
        rpc.queryRelease = new CountDownLatch(1);
        install(rpc);

        LoomPlayerSession.JoinAdmission first = LoomPlayerSession.beginJoin(null, PLAYER, false);
        assertEquals(LoomPlayerSession.JoinStatus.PENDING, first.poll());
        LoomPlayerSession.JoinAdmission second = LoomPlayerSession.beginJoin(null, PLAYER, true);
        assertEquals(LoomPlayerSession.JoinStatus.FAILED, second.poll());
        assertNotNull(second.failure());
        assertTrue(second.failure().getMessage().contains("already in progress"));
        rpc.queryRelease.countDown();
        assertFalse(first.context().transferred());
        assertEquals(LoomPlayerSession.JoinStatus.READY, first.poll());
        assertEquals(1, rpc.queries.get());
    }

    @Test
    void singletonCloseClosesTheClientAndExecutorExactlyOnce() throws Exception {
        FakeRpc rpc = new FakeRpc();
        install(rpc);
        ExecutorService executor = rpc.executor;
        LoomPlayerSession.closeRuntime();
        LoomPlayerSession.closeRuntime();
        assertEquals(1, rpc.closes.get());
        assertTrue(executor.isShutdown());
        assertTrue(executor.awaitTermination(1, TimeUnit.SECONDS));
    }

    @Test
    void transferLoopbackValidationIsFailClosed() {
        LoomPlayerSession.requireLoopback("127.0.0.1", 25565);
        LoomPlayerSession.requireLoopback("localhost", 1);
        LoomPlayerSession.requireLoopback("::1", 65_535);
        assertThrows(IllegalArgumentException.class, () -> LoomPlayerSession.requireLoopback("192.0.2.1", 25565));
        assertThrows(IllegalArgumentException.class, () -> LoomPlayerSession.requireLoopback("127.0.0.1", 0));
    }

    private static void install(FakeRpc rpc) {
        install(rpc, "node-b");
    }

    private static void install(FakeRpc rpc, String nodeId) {
        rpc.executor = Executors.newSingleThreadExecutor();
        LoomPlayerSession.installForTests(nodeId, rpc, rpc.executor);
    }

    private static void quiesceReady() {
        LoomPlayerMigration.quiesce(PLAYER, SOURCE_REGION);
        LoomPlayerMigration.markSealed(PLAYER, TRANSFER);
        LoomPlayerMigration.markTargetReady(PLAYER);
    }

    private static MinecraftServer sourceServer(FakeRpc rpc) throws ReflectiveOperationException {
        MinecraftServer server = mock(MinecraftServer.class);
        PlayerList players = mock(PlayerList.class);
        ServerPlayer player = mock(ServerPlayer.class);
        ServerGamePacketListenerImpl listener = mock(ServerGamePacketListenerImpl.class);
        Connection connection = mock(Connection.class);
        rpc.connection = connection;
        when(server.getPlayerList()).thenReturn(players);
        when(players.getPlayer(PLAYER)).thenReturn(player);
        when(connection.isConnected()).thenReturn(true);
        setField(player, ServerPlayer.class, "connection", listener);
        setField(listener, ServerGamePacketListenerImpl.class, "connection", connection);
        doAnswer(invocation -> {
            rpc.packets.incrementAndGet();
            rpc.events.add("send");
            return null;
        }).when(listener).send(any(ClientboundTransferPacket.class));
        return server;
    }

    private static MinecraftServer fileServer(Path temp) throws ReflectiveOperationException {
        MinecraftServer server = mock(MinecraftServer.class);
        PlayerList players = mock(PlayerList.class);
        PlayerDataStorage storage = mock(PlayerDataStorage.class);
        when(server.getPlayerList()).thenReturn(players);
        when(storage.getPlayerDir()).thenReturn(temp.resolve("players").toFile());
        when(server.getWorldPath(LevelResource.PLAYER_STATS_DIR)).thenReturn(temp.resolve("stats"));
        when(server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR)).thenReturn(temp.resolve("advancements"));
        setField(players, PlayerList.class, "playerIo", storage);
        return server;
    }

    private static LoomPlayerSession.Destination cacheCommittedJoin(FakeRpc rpc) throws Exception {
        byte[] snapshot = sourceSnapshot().encode();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.COMMITTED, true, snapshot);
        rpc.queryResponse = metadata;
        rpc.joinResponse = new PrepareJoinResult(metadata, true, snapshot);
        LoomPlayerSession.Destination destination = LoomPlayerSession.restoreDestination(
                metadata, rpc.joinResponse, target(), null);
        cacheDestination(destination);
        return destination;
    }

    private static ServerPlayer joiningPlayer(FakeRpc rpc, Connection connection, CountDownLatch disconnected) {
        ServerPlayer player = mock(ServerPlayer.class);
        when(player.getUUID()).thenReturn(PLAYER);
        doAnswer(invocation -> {
            Component reason = invocation.getArgument(0);
            rpc.disconnectReasons.add(reason.getString());
            rpc.events.add("disconnect");
            disconnected.countDown();
            return null;
        }).when(connection).disconnect(any(Component.class));
        return player;
    }

    private static void setField(Object target, Class<?> declaringClass, String name, Object value)
            throws ReflectiveOperationException {
        Field field = declaringClass.getField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    @SuppressWarnings("unchecked")
    private static void cacheDestination(LoomPlayerSession.Destination destination) throws ReflectiveOperationException {
        Field field = LoomPlayerSession.class.getDeclaredField("DESTINATIONS");
        field.setAccessible(true);
        ((Map<UUID, LoomPlayerSession.Destination>) field.get(null)).put(PLAYER, destination);
    }

    private static LoomPlayerDestination.TargetWorld target() {
        return new LoomPlayerDestination.TargetWorld(TARGET_WORLD, "region_104_100", "minecraft:overworld",
                1664.5, 70.0, 1600.5, 45.0F, -10.0F);
    }

    private static LoomPlayerSnapshot sourceSnapshot() throws Exception {
        CompoundTag root = new CompoundTag();
        root.putInt("DataVersion", 4700);
        root.store("UUID", UUIDUtil.CODEC, PLAYER);
        root.store("Pos", Vec3.CODEC, new Vec3(1600.5, 70.0, 1600.5));
        root.store("Rotation", Vec2.CODEC, new Vec2(12.0F, 34.0F));
        root.putString("Dimension", "minecraft:overworld");
        root.putString("world", "world");
        root.putLong("WorldUUIDMost", SOURCE_WORLD.getMostSignificantBits());
        root.putLong("WorldUUIDLeast", SOURCE_WORLD.getLeastSignificantBits());
        root.putString("PayloadMarker", "preserve-me");
        byte[] playerData;
        try (ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            NbtIo.writeCompressed(root, output);
            playerData = output.toByteArray();
        }
        return LoomPlayerSnapshot.of(PLAYER, playerData,
                "{\"stats\":{}}".getBytes(StandardCharsets.UTF_8),
                "{\"advancements\":{}}".getBytes(StandardCharsets.UTF_8));
    }

    private static PlayerSessionView pristine(String owner) {
        return new PlayerSessionView(1, PLAYER, 1, owner, PlayerSessionView.State.ACTIVE,
                "", "", "", 0, "", 0, false);
    }

    private static PlayerSessionView transferred(PlayerSessionView.State state) {
        return transferred(state, false);
    }

    private static PlayerSessionView transferred(PlayerSessionView.State state, boolean transferSent) {
        return session(PLAYER, state == PlayerSessionView.State.SEALED
                        || state == PlayerSessionView.State.TARGET_READY ? "" : "node-b",
                "node-a", "node-b", state, transferSent, CHECKSUM, 128);
    }

    private static PlayerSessionView transferred(PlayerSessionView.State state, boolean transferSent, byte[] snapshot) {
        return session(PLAYER, state == PlayerSessionView.State.SEALED
                        || state == PlayerSessionView.State.TARGET_READY ? "" : "node-b",
                "node-a", "node-b", state, transferSent, LoomPlayerSession.checksum(snapshot), snapshot.length);
    }

    private static PlayerSessionView session(UUID playerId, String owner, String source, String target,
                                             PlayerSessionView.State state, boolean transferSent,
                                             String checksum, long snapshotSize) {
        return new PlayerSessionView(1, playerId, 2, owner, state, source, target,
                TRANSFER, 1, checksum, snapshotSize, transferSent);
    }

    private static final class FakeRpc implements LoomPlayerSession.Rpc {
        private final AtomicInteger queries = new AtomicInteger();
        private final AtomicInteger acquires = new AtomicInteger();
        private final AtomicInteger prepareJoins = new AtomicInteger();
        private final AtomicInteger marks = new AtomicInteger();
        private final AtomicInteger joinCompletes = new AtomicInteger();
        private final AtomicInteger packets = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private volatile Connection connection;
        private final List<Boolean> prepareIntents = Collections.synchronizedList(new ArrayList<>());
        private final List<String> events = Collections.synchronizedList(new ArrayList<>());
        private final List<String> disconnectReasons = Collections.synchronizedList(new ArrayList<>());
        private volatile PlayerSessionView queryResponse;
        private volatile PlayerSessionView acquireResponse;
        private volatile PlayerSessionView commitResponse;
        private volatile PlayerSessionView markResponse;
        private volatile PlayerSessionView joinCompleteResponse;
        private volatile PrepareJoinResult joinResponse;
        private volatile RuntimeException markFailure;
        private volatile RuntimeException joinFailure;
        private volatile Runnable markSideEffect;
        private volatile Runnable commitSideEffect;
        private volatile Runnable joinSideEffect;
        private volatile CountDownLatch joinSuccess;
        private volatile UUID lastPreparePlayer;
        private volatile String lastPrepareTransfer;
        private volatile long lastPrepareEpoch;
        private volatile String lastPrepareChecksum;
        private volatile UUID lastMarkPlayer;
        private volatile String lastMarkTransfer;
        private volatile long lastMarkEpoch;
        private volatile String lastMarkChecksum;
        private volatile UUID lastJoinPlayer;
        private volatile String lastJoinTransfer;
        private volatile long lastJoinEpoch;
        private volatile String lastJoinChecksum;
        private volatile boolean localSentAtMark;
        private volatile boolean notFound;
        private volatile CountDownLatch queryRelease;
        private volatile ExecutorService executor;

        @Override
        public PlayerSessionView acquire(UUID playerId) {
            this.acquires.incrementAndGet();
            return this.acquireResponse;
        }

        @Override
        public PlayerSessionView query(UUID playerId) {
            this.queries.incrementAndGet();
            CountDownLatch release = this.queryRelease;
            if (release != null) {
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("query latch timed out");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            }
            if (this.notFound) throw new StatusRuntimeException(Status.NOT_FOUND);
            return this.queryResponse;
        }

        @Override
        public PrepareJoinResult prepareJoin(UUID playerId, String transferId, long epoch, String checksum,
                                             boolean transferredIntent) {
            this.prepareJoins.incrementAndGet();
            this.prepareIntents.add(transferredIntent);
            this.lastPreparePlayer = playerId;
            this.lastPrepareTransfer = transferId;
            this.lastPrepareEpoch = epoch;
            this.lastPrepareChecksum = checksum;
            return this.joinResponse;
        }

        @Override public PlayerSessionView begin(UUID id, long epoch, String target, String transferId) {
            throw new AssertionError("unexpected begin");
        }
        @Override public PlayerSessionView seal(UUID id, String transferId, long epoch, byte[] snapshot, String checksum) {
            throw new AssertionError("unexpected seal");
        }
        @Override public PlayerSessionView targetReady(UUID id, String transferId, long epoch, String checksum) {
            throw new AssertionError("unexpected targetReady");
        }
        @Override public PlayerSessionView commit(UUID id, String transferId, long epoch, String checksum) {
            if (this.commitSideEffect != null) this.commitSideEffect.run();
            return this.commitResponse;
        }
        @Override public PlayerSessionView markTransferSent(UUID id, String transferId, long epoch, String checksum) {
            this.marks.incrementAndGet();
            this.localSentAtMark = LoomPlayerMigration.isTransferSent(id);
            this.lastMarkPlayer = id;
            this.lastMarkTransfer = transferId;
            this.lastMarkEpoch = epoch;
            this.lastMarkChecksum = checksum;
            this.events.add("mark");
            if (this.markSideEffect != null) this.markSideEffect.run();
            if (this.markFailure != null) throw this.markFailure;
            return this.markResponse;
        }
        @Override public PlayerSessionView joinComplete(UUID id, String transferId, long epoch, String checksum) {
            this.joinCompletes.incrementAndGet();
            this.lastJoinPlayer = id;
            this.lastJoinTransfer = transferId;
            this.lastJoinEpoch = epoch;
            this.lastJoinChecksum = checksum;
            this.events.add("joinComplete");
            if (this.joinSideEffect != null) this.joinSideEffect.run();
            if (this.joinFailure != null) throw this.joinFailure;
            if (this.joinSuccess != null) this.joinSuccess.countDown();
            return this.joinCompleteResponse;
        }
        @Override public void close() { this.closes.incrementAndGet(); }
    }
}

/** Keeps this focused suite discoverable by the repository's *TestSuite scan. */
@Suite
@SelectClasses(LoomPlayerSessionTest.class)
final class LoomPlayerSessionTestSuite {
}
