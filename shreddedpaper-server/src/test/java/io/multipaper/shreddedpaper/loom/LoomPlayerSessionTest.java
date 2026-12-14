package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.PlayerSessionView;
import mc.weavery.loom.region.PrepareJoinResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
final class LoomPlayerSessionTest {
    private static final UUID PLAYER = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
    private static final String TRANSFER = "0123456789abcdef0123456789abcdef";
    private static final String CHECKSUM = "a".repeat(64);

    @BeforeAll
    static void installConfiguration() throws ReflectiveOperationException {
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
        PlayerSessionView metadata = transferred(PlayerSessionView.State.COMMITTED);
        rpc.queryResponse = metadata;
        byte[] snapshot = LoomPlayerSnapshot.of(PLAYER, "data".getBytes(StandardCharsets.UTF_8), null, null).encode();
        rpc.joinResponse = new PrepareJoinResult(metadata, true, snapshot);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, true);
        CompletionException failure = assertThrows(CompletionException.class, admission::context);
        assertTrue(failure.getCause().getMessage().contains("prepare-target"));
        assertEquals(1, rpc.prepareJoins.get());
    }

    @Test
    void completedTargetAllowsIdempotentOrdinaryReconnectWithoutRestore() {
        FakeRpc rpc = new FakeRpc();
        PlayerSessionView metadata = transferred(PlayerSessionView.State.ACTIVE);
        rpc.queryResponse = metadata;
        rpc.joinResponse = new PrepareJoinResult(metadata, false, new byte[0]);
        install(rpc);

        LoomPlayerSession.JoinAdmission admission = LoomPlayerSession.beginJoin(null, PLAYER, false);
        assertTrue(admission.context().transferred());
        assertEquals(LoomPlayerSession.JoinStatus.READY, admission.poll());
        assertEquals(1, rpc.prepareJoins.get());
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
        rpc.executor = Executors.newSingleThreadExecutor();
        LoomPlayerSession.installForTests("node-b", rpc, rpc.executor);
    }

    private static PlayerSessionView pristine(String owner) {
        return new PlayerSessionView(1, PLAYER, 1, owner, PlayerSessionView.State.ACTIVE,
                "", "", "", 0, "", 0);
    }

    private static PlayerSessionView transferred(PlayerSessionView.State state) {
        return new PlayerSessionView(1, PLAYER, 2, state == PlayerSessionView.State.SEALED
                || state == PlayerSessionView.State.TARGET_READY ? "" : "node-b", state,
                "node-a", "node-b", TRANSFER, 1, CHECKSUM, 128);
    }

    private static final class FakeRpc implements LoomPlayerSession.Rpc {
        private final AtomicInteger queries = new AtomicInteger();
        private final AtomicInteger acquires = new AtomicInteger();
        private final AtomicInteger prepareJoins = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private volatile PlayerSessionView queryResponse;
        private volatile PlayerSessionView acquireResponse;
        private volatile PrepareJoinResult joinResponse;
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
        public PrepareJoinResult prepareJoin(UUID playerId, String transferId, long epoch, String checksum) {
            this.prepareJoins.incrementAndGet();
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
            throw new AssertionError("unexpected commit");
        }
        @Override public PlayerSessionView joinComplete(UUID id, String transferId, long epoch, String checksum) {
            throw new AssertionError("unexpected joinComplete");
        }
        @Override public void close() { this.closes.incrementAndGet(); }
    }
}

/** Keeps this focused suite discoverable by the repository's *TestSuite scan. */
@Suite
@SelectClasses(LoomPlayerSessionTest.class)
final class LoomPlayerSessionTestSuite {
}
