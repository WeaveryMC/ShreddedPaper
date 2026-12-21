package io.multipaper.shreddedpaper.loom;

import net.minecraft.core.registries.Registries;
import net.minecraft.network.protocol.game.ClientboundLoginPacket;
import net.minecraft.network.protocol.game.ClientboundPlayerPositionPacket;
import net.minecraft.network.protocol.game.ClientboundRespawnPacket;
import net.minecraft.network.protocol.game.CommonPlayerSpawnInfo;
import net.minecraft.network.protocol.game.ServerboundAcceptTeleportationPacket;
import net.minecraft.network.protocol.common.ClientboundTransferPacket;
import net.minecraft.resources.Identifier;
import net.minecraft.resources.ResourceKey;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.level.GameType;
import net.minecraft.world.level.Level;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomRealPlayerClientTest {
    private static final String PREFIX = "io.multipaper.shreddedpaper.loom.LoomRealPlayerClient$";
    private static final Class<?> OPTIONS = nested("Options");
    private static final Class<?> TRANSFER_OPTIONS = nested("TransferOptions");
    private static final Class<?> SESSION_PLAN = nested("SessionPlan");
    private static final Class<?> SESSION = nested("Session");
    private static final Class<?> STDIN_REQUEST = nested("StdinRequest");
    private static final Class<?> AUTO_OPTIONS = nested("AutoReconnectOptions");

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void markHoldDefaultsToTransferAndReusesExplicitResume() throws Exception {
        Object options = parse("--require-transfer", "--pause-before-transfer");
        Object transfer = call(options, "transfer");
        assertTrue((Boolean) call(transfer, "pauseBeforeTransfer"));
        assertFalse((Boolean) call(transfer, "recoveryLogin"));
        assertNull(call(transfer, "joinFailureRecovery"));

        LoomRealPlayerClient client = client(options);
        events(client).offer(newInstance(STDIN_REQUEST, new Class<?>[]{String.class}, "resume-transfer"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1L);
        assertNull(call(client, "awaitTransferResume", new Class<?>[]{long.class}, deadline));
    }

    @Test
    void transferRetryUsesTransferIntentAndTheOriginalPlacementPlan() throws Exception {
        Object options = parse("--place-after-transfer", "11", "12", "13",
                "--join-failure-recovery", "transfer");
        Object previous = session(options, 2);
        Object recovery = call(call(options, "transfer"), "joinFailureRecovery");

        assertEquals("TRANSFER", ((Enum<?>) recovery).name());
        assertEquals("transfer", field(recovery, "retry"));
        assertEquals("retained", field(recovery, "restore"));
        assertTrue((Boolean) call(recovery, "transferIntent"));
        Object plan = call(recovery, "plan", new Class<?>[]{SESSION}, previous);
        assertSame(field(previous, "plan"), plan);
        assertTrue((Boolean) call(plan, "place"));
    }

    @Test
    void loginRetryUsesFirstTargetSpawnWithoutPlacementReplay() throws Exception {
        Object options = parse("--place-after-transfer", "11", "12", "13",
                "--join-failure-recovery", "login");
        Object previous = session(options, 2);
        setField(previous, "position", new PositionMoveRotation(
                new Vec3(10.5D, 101.0D, 12.5D), Vec3.ZERO, 15.0F, 20.0F));
        Object recovery = call(call(options, "transfer"), "joinFailureRecovery");

        assertEquals("LOGIN", ((Enum<?>) recovery).name());
        assertEquals("login", field(recovery, "retry"));
        assertEquals("none", field(recovery, "restore"));
        assertFalse((Boolean) call(recovery, "transferIntent"));
        Object plan = call(recovery, "plan", new Class<?>[]{SESSION}, previous);
        assertFalse((Boolean) call(plan, "place"));
        assertEquals(1.0D, (Double) call(plan, "x"));
        assertEquals(64.0D, (Double) call(plan, "y"));
        assertEquals(2.0D, (Double) call(plan, "z"));
        assertSame(field(previous, "target"), call(plan, "target"));
    }

    @Test
    void failedTargetDisconnectIsSpecialOnlyWithExplicitOptIn() throws Exception {
        Object ordinaryOptions = parse("--require-transfer");
        LoomRealPlayerClient ordinary = client(ordinaryOptions);
        Object ordinarySession = session(ordinaryOptions, 2);
        setField(ordinary, "session", ordinarySession);
        ((CountDownLatch) field(ordinarySession, "playLogin")).countDown();
        assertFalse((Boolean) call(ordinary, "markJoinFailure", new Class<?>[]{SESSION}, ordinarySession));
        assertFalse((Boolean) field(ordinarySession, "joinFailed"));

        Object recoveryOptions = parse("--join-failure-recovery", "transfer");
        LoomRealPlayerClient recovery = client(recoveryOptions);
        Object failedTarget = session(recoveryOptions, 2);
        setField(recovery, "session", failedTarget);
        assertFalse((Boolean) call(recovery, "markJoinFailure", new Class<?>[]{SESSION}, failedTarget));
        ((CountDownLatch) field(failedTarget, "playLogin")).countDown();
        assertTrue((Boolean) call(recovery, "markJoinFailure", new Class<?>[]{SESSION}, failedTarget));
        assertTrue((Boolean) field(failedTarget, "joinFailed"));
        assertNull(((AtomicReference<?>) field(recovery, "failure")).get());

        Object source = session(recoveryOptions, 1);
        ((CountDownLatch) field(source, "playLogin")).countDown();
        setField(recovery, "session", source);
        assertFalse((Boolean) call(recovery, "markJoinFailure", new Class<?>[]{SESSION}, source));
    }

    @Test
    void closedConnectionIsHandledEvenWithoutConnectionTick() throws Exception {
        Object options = parse("--join-failure-recovery", "transfer");
        LoomRealPlayerClient client = client(options);
        Object failedTarget = session(options, 2);
        setField(client, "session", failedTarget);
        ((CountDownLatch) field(failedTarget, "playLogin")).countDown();
        call(client, "initializeNetworkConfiguration", new Class<?>[0]);
        if (io.papermc.paper.configuration.GlobalConfiguration.get().misc == null) {
            io.papermc.paper.configuration.GlobalConfiguration.get().misc =
                    io.papermc.paper.configuration.GlobalConfiguration.get().new Misc();
        }
        net.minecraft.network.Connection connection = org.mockito.Mockito.mock(net.minecraft.network.Connection.class);
        setField(failedTarget, "connection", connection);
        org.mockito.Mockito.when(connection.isConnected()).thenReturn(false);
        org.mockito.Mockito.doAnswer(invocation -> {
            setField(failedTarget, "joinFailed", true);
            return null;
        }).when(connection).handleDisconnection();

        Exception failure = assertThrows(Exception.class, () -> call(client, "await",
                new Class<?>[]{SESSION, CountDownLatch.class, Long.class, long.class, String.class},
                failedTarget, new CountDownLatch(1), null, 1L, "test disconnect"));
        assertEquals("JoinFailureException", failure.getClass().getSimpleName());
        org.mockito.Mockito.verify(connection).handleDisconnection();
    }

    @Test
    void cyclePlanningUsesExactSpawnsAndNeverReplaysPlacement() throws Exception {
        Object options = parse("--place-after-transfer", "11", "12", "13",
                "--transfer-cycles", "3",
                "--cycle-spawn", "10.5", "101.0", "12.5",
                "--cycle-spawn", "20.25", "102.5", "22.75",
                "--cycle-spawn", "30.0", "103.25", "32.125");
        Object transfer = call(options, "transfer");
        double[][] expected = {
                {10.5D, 101.0D, 12.5D},
                {20.25D, 102.5D, 22.75D},
                {30.0D, 103.25D, 32.125D}
        };

        assertTrue((Boolean) call(transfer, "cycleMode"));
        assertEquals(3, call(transfer, "transferCycles"));
        for (int cycle = 1; cycle <= expected.length; cycle++) {
            Object plan = call(SESSION_PLAN, "afterTransfer",
                    new Class<?>[]{OPTIONS, TRANSFER_OPTIONS, int.class}, options, transfer, cycle);
            assertEquals(expected[cycle - 1][0], (Double) call(plan, "x"));
            assertEquals(expected[cycle - 1][1], (Double) call(plan, "y"));
            assertEquals(expected[cycle - 1][2], (Double) call(plan, "z"));
            assertEquals(cycle == 1, (Boolean) call(plan, "place"));
        }

        Object firstCycle = call(SESSION_PLAN, "afterTransfer",
                new Class<?>[]{OPTIONS, TRANSFER_OPTIONS}, options, transfer);
        assertEquals(10.5D, (Double) call(firstCycle, "x"));
        assertTrue((Boolean) call(firstCycle, "place"));
    }

    @Test
    void legacyTransferPlanningDoesNotEnableCycleMode() throws Exception {
        Object options = parse("--expect-transfer-pos", "8.5", "80.0", "9.5",
                "--place-after-transfer", "11", "12", "13");
        Object transfer = call(options, "transfer");

        assertFalse((Boolean) call(transfer, "cycleMode"));
        Object plan = call(SESSION_PLAN, "afterTransfer",
                new Class<?>[]{OPTIONS, TRANSFER_OPTIONS}, options, transfer);
        assertEquals(8.5D, (Double) call(plan, "x"));
        assertEquals(80.0D, (Double) call(plan, "y"));
        assertEquals(9.5D, (Double) call(plan, "z"));
        assertTrue((Boolean) call(plan, "place"));
    }

    @Test
    void soakCrashBUsesLoginRecoveryOnlyForOddCycles() throws Exception {
        Object options = parse("--transfer-cycles", "3", "--recovery-login", "--soak-crash-b",
                "--cycle-spawn", "10.5", "101.0", "12.5",
                "--cycle-spawn", "20.5", "102.0", "22.5",
                "--cycle-spawn", "30.5", "103.0", "32.5");
        Object transfer = call(options, "transfer");

        assertFalse((Boolean) call(transfer, "transferIntent", new Class<?>[]{int.class}, 1));
        assertTrue((Boolean) call(transfer, "transferIntent", new Class<?>[]{int.class}, 2));
        assertFalse((Boolean) call(transfer, "transferIntent", new Class<?>[]{int.class}, 3));

        Object firstTarget = session(options, 2, 1);
        Object reconnect = call(SESSION_PLAN, "afterRecoveryReconnect",
                new Class<?>[]{TRANSFER_OPTIONS, SESSION}, transfer, firstTarget);
        assertEquals(10.5D, (Double) call(reconnect, "x"));
        assertEquals(101.0D, (Double) call(reconnect, "y"));
        assertEquals(12.5D, (Double) call(reconnect, "z"));
        assertFalse((Boolean) call(reconnect, "place"));
    }

    @Test
    void cycleRequestsTrackSourceCycleAndExpectedDisconnect() throws Exception {
        Object options = parse("--transfer-cycles", "2",
                "--cycle-spawn", "10.5", "101.0", "12.5",
                "--cycle-spawn", "20.5", "102.0", "22.5");
        LoomRealPlayerClient client = client(options);
        Object source = session(options, 1, 0);
        setField(client, "session", source);

        call(client, "requestTransfer", new Class<?>[]{SESSION, ClientboundTransferPacket.class},
                source, new ClientboundTransferPacket("127.0.0.1", 25566));
        assertTrue((Boolean) call(client, "isExpectedTransferDisconnect", new Class<?>[]{SESSION}, source));
        Object firstRequest = events(client).poll();
        assertEquals(1, field(firstRequest, "sourceSession"));
        assertEquals(1, field(firstRequest, "cycle"));

        Object firstTarget = session(options, 2, 1);
        setField(client, "session", firstTarget);
        ((AtomicBoolean) field(client, "transferRequested")).set(false);
        call(client, "requestTransfer", new Class<?>[]{SESSION, ClientboundTransferPacket.class},
                firstTarget, new ClientboundTransferPacket("127.0.0.1", 25565));
        assertTrue((Boolean) call(client, "isExpectedTransferDisconnect", new Class<?>[]{SESSION}, source));
        assertTrue((Boolean) call(client, "isExpectedTransferDisconnect", new Class<?>[]{SESSION}, firstTarget));
        Object secondRequest = events(client).poll();
        assertEquals(2, field(secondRequest, "sourceSession"));
        assertEquals(2, field(secondRequest, "cycle"));

        Object secondTarget = session(options, 3, 2);
        assertFalse((Boolean) call(client, "isExpectedTransferDisconnect", new Class<?>[]{SESSION}, secondTarget));
        setField(client, "session", secondTarget);
        ((AtomicBoolean) field(client, "transferRequested")).set(false);
        Exception failure = assertThrows(Exception.class,
                () -> call(client, "requestTransfer", new Class<?>[]{SESSION, ClientboundTransferPacket.class},
                        secondTarget, new ClientboundTransferPacket("127.0.0.1", 25566)));
        assertTrue(failure.getMessage().contains("configured 2 transfer cycles"));
    }

    @Test
    void rejectsInvalidCycleConfiguration() {
        List<String[]> invalid = List.of(
                new String[]{"--transfer-cycles"},
                new String[]{"--transfer-cycles", "0"},
                new String[]{"--transfer-cycles", "17"},
                new String[]{"--transfer-cycles", "two"},
                new String[]{"--transfer-cycles", "1"},
                new String[]{"--transfer-cycles", "2",
                        "--cycle-spawn", "1", "2", "3"},
                new String[]{"--transfer-cycles", "1",
                        "--cycle-spawn", "1", "2", "3", "--cycle-spawn", "4", "5", "6"},
                new String[]{"--cycle-spawn", "1", "2", "3"},
                new String[]{"--transfer-cycles", "1", "--cycle-spawn", "1", "2"},
                new String[]{"--transfer-cycles", "1", "--cycle-spawn", "NaN", "2", "3"},
                new String[]{"--transfer-cycles", "1", "--transfer-cycles", "1",
                        "--cycle-spawn", "1", "2", "3"},
                new String[]{"--transfer-cycles", "1", "--expect-transfer-pos", "1", "2", "3",
                        "--cycle-spawn", "1", "2", "3"},
                new String[]{"--transfer-cycles", "1", "--recovery-login",
                        "--cycle-spawn", "1", "2", "3"},
                new String[]{"--recovery-login", "--soak-crash-b"},
                new String[]{"--transfer-cycles", "1", "--soak-crash-b",
                        "--cycle-spawn", "1", "2", "3"}
        );
        for (String[] arguments : invalid) {
            assertThrows(IllegalArgumentException.class, () -> parse(arguments));
        }
    }

    @Test
    void rejectsAmbiguousOrUnknownRecoveryControls() {
        assertThrows(IllegalArgumentException.class, () -> parse("--join-failure-recovery", "other"));
        assertThrows(IllegalArgumentException.class, () -> parse("--join-failure-recovery"));
        assertThrows(IllegalArgumentException.class, () -> parse(
                "--recovery-login", "--join-failure-recovery", "login"));
    }


    @Test
    void autoReconnectParsesDefaultsAndExplicitOptions() throws Exception {
        Object defaults = parse("--auto-reconnect");
        assertNull(call(defaults, "transfer"));
        Object auto = call(defaults, "autoReconnect");
        assertNotNull(auto);
        assertEquals(300L, ((Number) call(auto, "timeoutSeconds")).longValue());
        assertEquals(250L, ((Number) call(auto, "intervalMillis")).longValue());
        assertEquals(5000L, ((Number) call(auto, "attemptTimeoutMillis")).longValue());
        assertEquals(1000L, ((Number) call(auto, "connectTimeoutMillis")).longValue());
        assertNull(call(auto, "targetFile"));
        assertNull(call(auto, "reconnectSpawn"));
        assertNull(call(auto, "reconnectPlace"));
        assertFalse((Boolean) call(auto, "hasExpectedSpawn"));
        assertFalse((Boolean) call(auto, "placeOnReconnect"));

        Object explicit = parse("--auto-reconnect", "--reconnect-timeout", "120",
                "--reconnect-interval-ms", "500", "--reconnect-attempt-timeout-ms", "2000",
                "--reconnect-connect-timeout-ms", "300",
                "--reconnect-target-file", "/tmp/loom-auto-reconnect-target",
                "--reconnect-spawn", "12805.5", "101.0", "12805.5",
                "--reconnect-place", "12805", "101", "12806");
        assertNull(call(explicit, "transfer"));
        Object explicitAuto = call(explicit, "autoReconnect");
        assertEquals(120L, ((Number) call(explicitAuto, "timeoutSeconds")).longValue());
        assertEquals(500L, ((Number) call(explicitAuto, "intervalMillis")).longValue());
        assertEquals(2000L, ((Number) call(explicitAuto, "attemptTimeoutMillis")).longValue());
        assertEquals(300L, ((Number) call(explicitAuto, "connectTimeoutMillis")).longValue());
        assertEquals(java.nio.file.Path.of("/tmp/loom-auto-reconnect-target"), call(explicitAuto, "targetFile"));
        assertTrue((Boolean) call(explicitAuto, "hasExpectedSpawn"));
        assertTrue((Boolean) call(explicitAuto, "placeOnReconnect"));
        Object spawn = call(explicitAuto, "reconnectSpawn");
        assertEquals(12805.5D, (Double) call(spawn, "x"));
        assertEquals(101.0D, (Double) call(spawn, "y"));
        assertEquals(12805.5D, (Double) call(spawn, "z"));
        net.minecraft.core.BlockPos place = (net.minecraft.core.BlockPos) call(explicitAuto, "reconnectPlace");
        assertEquals(12805, place.getX());
        assertEquals(101, place.getY());
        assertEquals(12806, place.getZ());
    }

    @Test
    void rejectsInvalidAutoReconnectConfiguration() {
        List<String[]> invalid = List.of(
                new String[]{"--auto-reconnect", "--require-transfer"},
                new String[]{"--auto-reconnect", "--place-after-transfer", "1", "2", "3"},
                new String[]{"--auto-reconnect", "--expect-transfer-pos", "1", "2", "3"},
                new String[]{"--auto-reconnect", "--transfer-cycles", "1", "--cycle-spawn", "1", "2", "3"},
                new String[]{"--reconnect-timeout", "10"},
                new String[]{"--reconnect-interval-ms", "250"},
                new String[]{"--reconnect-attempt-timeout-ms", "1000"},
                new String[]{"--reconnect-target-file", "/tmp/x"},
                new String[]{"--reconnect-spawn", "1", "2", "3"},
                new String[]{"--reconnect-place", "1", "2", "3"},
                new String[]{"--auto-reconnect", "--reconnect-timeout", "0"},
                new String[]{"--auto-reconnect", "--reconnect-timeout", "3601"},
                new String[]{"--auto-reconnect", "--reconnect-timeout"},
                new String[]{"--auto-reconnect", "--reconnect-interval-ms", "9"},
                new String[]{"--auto-reconnect", "--reconnect-interval-ms", "60001"},
                new String[]{"--auto-reconnect", "--reconnect-interval-ms"},
                new String[]{"--auto-reconnect", "--reconnect-attempt-timeout-ms", "99"},
                new String[]{"--auto-reconnect", "--reconnect-attempt-timeout-ms", "60001"},
                new String[]{"--auto-reconnect", "--reconnect-attempt-timeout-ms"},
                new String[]{"--auto-reconnect", "--reconnect-connect-timeout-ms", "49"},
                new String[]{"--auto-reconnect", "--reconnect-connect-timeout-ms", "60001"},
                new String[]{"--auto-reconnect", "--reconnect-connect-timeout-ms"},
                new String[]{"--auto-reconnect", "--reconnect-target-file"},
                new String[]{"--auto-reconnect", "--reconnect-target-file", ""},
                new String[]{"--auto-reconnect", "--reconnect-spawn", "1", "2"},
                new String[]{"--auto-reconnect", "--reconnect-spawn", "NaN", "2", "3"},
                new String[]{"--auto-reconnect", "--reconnect-place", "1", "2"},
                new String[]{"--auto-reconnect", "--unknown-option"}
        );
        for (String[] arguments : invalid) {
            assertThrows(IllegalArgumentException.class, () -> parse(arguments));
        }
    }

    @Test
    void autoReconnectPlanUsesExpectedSpawnAndOptionalPlacement() throws Exception {
        Object options = parse("--auto-reconnect", "--reconnect-spawn", "10.5", "64.0", "12.5",
                "--reconnect-place", "11", "65", "13");
        Object auto = call(options, "autoReconnect");
        Object plan = call(SESSION_PLAN, "afterAutoReconnect", new Class<?>[]{AUTO_OPTIONS, SESSION},
                auto, autoSession(options, 1));
        assertEquals(10.5D, (Double) call(plan, "x"));
        assertEquals(64.0D, (Double) call(plan, "y"));
        assertEquals(12.5D, (Double) call(plan, "z"));
        assertTrue((Boolean) call(plan, "place"));
        assertTrue((Boolean) call(plan, "expectSpawn"));
        assertEquals(11, ((net.minecraft.core.BlockPos) call(plan, "target")).getX());

        Object noPlacement = parse("--auto-reconnect");
        Object noPlacementPlan = call(SESSION_PLAN, "afterAutoReconnect", new Class<?>[]{AUTO_OPTIONS, SESSION},
                call(noPlacement, "autoReconnect"), autoSession(noPlacement, 1));
        assertFalse((Boolean) call(noPlacementPlan, "place"));
        assertFalse((Boolean) call(noPlacementPlan, "expectSpawn"));

        Object placeOnly = parse("--auto-reconnect", "--reconnect-place", "11", "65", "13");
        Object placeOnlyPlan = call(SESSION_PLAN, "afterAutoReconnect", new Class<?>[]{AUTO_OPTIONS, SESSION},
                call(placeOnly, "autoReconnect"), autoSession(placeOnly, 1));
        assertTrue((Boolean) call(placeOnlyPlan, "place"));
        assertFalse((Boolean) call(placeOnlyPlan, "expectSpawn"));
    }

    @Test
    void legacySessionPlansKeepExpectedSpawnRequirement() throws Exception {
        Object options = parse("--place-after-transfer", "11", "12", "13");
        Object initial = call(SESSION_PLAN, "initial", new Class<?>[]{OPTIONS}, options);
        assertTrue((Boolean) call(initial, "expectSpawn"));
        Object transfer = call(options, "transfer");
        Object afterTransfer = call(SESSION_PLAN, "afterTransfer", new Class<?>[]{OPTIONS, TRANSFER_OPTIONS},
                options, transfer);
        assertTrue((Boolean) call(afterTransfer, "expectSpawn"));
        Object previous = session(options, 2);
        Object recovery = call(SESSION_PLAN, "afterJoinFailureLogin", new Class<?>[]{SESSION}, previous);
        assertTrue((Boolean) call(recovery, "expectSpawn"));
    }

    @Test
    void autoReconnectDisconnectMarksSessionAbortWithoutFailure() throws Exception {
        Object autoOptions = parse("--auto-reconnect");
        LoomRealPlayerClient autoClient = client(autoOptions);
        Object autoSession = autoSession(autoOptions, 2);
        setField(autoClient, "session", autoSession);
        assertTrue((Boolean) call(autoClient, "handleAutoReconnectDisconnect",
                new Class<?>[]{SESSION, String.class, boolean.class, String.class},
                autoSession, "PLAY", true, "server disconnected during PLAY: You logged in from another location"));
        assertTrue((Boolean) field(autoSession, "autoAbort"));
        assertTrue((Boolean) field(autoSession, "autoAbortKicked"));
        assertEquals("PLAY", field(autoSession, "autoAbortProtocol"));
        assertNull(((AtomicReference<?>) field(autoClient, "failure")).get());

        Object staleSession = autoSession(autoOptions, 3);
        assertFalse((Boolean) call(autoClient, "handleAutoReconnectDisconnect",
                new Class<?>[]{SESSION, String.class, boolean.class, String.class},
                staleSession, "PLAY", true, "stale"));
        assertFalse((Boolean) field(staleSession, "autoAbort"));

        Object ordinaryOptions = parse("--require-transfer");
        LoomRealPlayerClient ordinary = client(ordinaryOptions);
        Object ordinarySession = session(ordinaryOptions, 2);
        setField(ordinary, "session", ordinarySession);
        assertFalse((Boolean) call(ordinary, "handleAutoReconnectDisconnect",
                new Class<?>[]{SESSION, String.class, boolean.class, String.class},
                ordinarySession, "PLAY", true, "reason"));
        assertFalse((Boolean) field(ordinarySession, "autoAbort"));
        assertNull(((AtomicReference<?>) field(ordinary, "failure")).get());
    }

    @Test
    void reconnectTargetFileParsingAcceptsHostPortFormsAndRejectsInvalid() throws Exception {
        Object target = call(LoomRealPlayerClient.class, "parseReconnectTarget", new Class<?>[]{String.class},
                "# entry target\n127.0.0.1 25575\n");
        assertEquals("127.0.0.1", call(target, "host"));
        assertEquals(25575, call(target, "port"));
        Object colon = call(LoomRealPlayerClient.class, "parseReconnectTarget", new Class<?>[]{String.class},
                "\n 127.0.0.1:25576 \n");
        assertEquals("127.0.0.1", call(colon, "host"));
        assertEquals(25576, call(colon, "port"));
        assertNull(call(LoomRealPlayerClient.class, "parseReconnectTarget", new Class<?>[]{String.class}, "garbage"));
        assertNull(call(LoomRealPlayerClient.class, "parseReconnectTarget", new Class<?>[]{String.class}, "127.0.0.1 70000"));
        assertNull(call(LoomRealPlayerClient.class, "parseReconnectTarget", new Class<?>[]{String.class}, ""));
    }

    @Test
    void targetFileChangeWakesReconnectSleepEarly() throws Exception {
        Path target = Files.createTempFile("loom-reconnect-target-", ".txt");
        try {
            Files.writeString(target, "127.0.0.1 25566\n");
            Object options = parseWithPort(25565, "--auto-reconnect", "--reconnect-target-file", target.toString(),
                    "--reconnect-interval-ms", "2000");
            LoomRealPlayerClient client = client(options);
            Object auto = call(options, "autoReconnect");
            long start = System.nanoTime();
            Object result = call(client, "sleepBeforeNextReconnect", new Class<?>[]{long.class, AUTO_OPTIONS,
                    String.class, int.class}, 2000L, auto, "127.0.0.1", 25565);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(Boolean.TRUE, result);
            assertTrue(elapsedMillis < 500L, "target change should wake the reconnect sleep early, elapsed " + elapsedMillis);
        } finally {
            Files.deleteIfExists(target);
        }
    }

    @Test
    void targetFileChangeAbortsOnlyBeforeJoinedAttempt() throws Exception {
        Path target = Files.createTempFile("loom-reconnect-target-", ".txt");
        try {
            Files.writeString(target, "127.0.0.1 25566\n");
            Object options = parseWithPort(25565, "--auto-reconnect", "--reconnect-target-file", target.toString());
            LoomRealPlayerClient client = client(options);
            Object session = autoSession(options, 2);
            setField(session, "reconnectAttempt", 2);
            IOException failure = assertThrows(IOException.class, () -> call(client, "throwIfTargetChanged",
                    new Class<?>[]{SESSION}, session));
            assertTrue(failure.getMessage().contains("target changed from 127.0.0.1:25565 to 127.0.0.1:25566"),
                    failure.getMessage());
            setField(session, "joined", true);
            call(client, "throwIfTargetChanged", new Class<?>[]{SESSION}, session);
        } finally {
            Files.deleteIfExists(target);
        }
    }


    @Test
    void reconnectCancelDuringWaitReturnsFalseWithoutReconnect() throws Exception {
        Object options = parse("--auto-reconnect", "--reconnect-timeout", "30");
        LoomRealPlayerClient client = client(options);
        Object previous = autoSession(options, 1);
        setField(client, "session", previous);
        @SuppressWarnings("unchecked")
        LinkedBlockingQueue<String> stdin = (LinkedBlockingQueue<String>) field(client, "stdinLines");
        stdin.offer("");
        Object result = call(client, "reconnectLoop", new Class<?>[]{SESSION, long.class}, previous, System.currentTimeMillis());
        assertEquals(Boolean.FALSE, result);
        assertNull(((AtomicReference<?>) field(client, "failure")).get());
    }

    @Test
    void reconnectLoopTimesOutAfterConfiguredDeadline() throws Exception {
        Object options = parseWithPort(1, "--auto-reconnect", "--reconnect-timeout", "1",
                "--reconnect-interval-ms", "10", "--reconnect-attempt-timeout-ms", "100");
        LoomRealPlayerClient client = client(options);
        call(client, "initializeNetworkConfiguration", new Class<?>[0]);
        net.minecraft.server.network.EventLoopGroupHolder holder = net.minecraft.server.network.EventLoopGroupHolder.remote(
                InetSocketAddress.createUnresolved("127.0.0.1", 1), false);
        setField(client, "eventLoopGroupHolder", holder);
        try {
            Object previous = autoSession(options, 1);
            setField(client, "session", previous);
            long start = System.nanoTime();
            IOException failure = assertThrows(IOException.class, () -> call(client, "reconnectLoop",
                    new Class<?>[]{SESSION, long.class}, previous, System.currentTimeMillis()));
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(failure.getMessage().contains("auto reconnect timed out"), failure.getMessage());
            assertTrue(elapsedMillis >= 800L && elapsedMillis < 10_000L, "elapsed " + elapsedMillis);
            assertNull(((AtomicReference<?>) field(client, "failure")).get());
        } finally {
            call(client, "closeEventLoopGroup");
        }
    }

    @Test
    void moveNearTargetUsesLiveYOnlyInAutoReconnectMode() throws Exception {
        Object autoOptions = parse("--auto-reconnect");
        LoomRealPlayerClient autoClient = client(autoOptions);
        call(autoClient, "initializeNetworkConfiguration", new Class<?>[0]);
        Object autoSession = autoSession(autoOptions, 1);
        setField(autoSession, "position", new PositionMoveRotation(
                new Vec3(10.5D, -60.0D, 12.5D), Vec3.ZERO, 0.0F, 0.0F));
        setField(autoSession, "connection", org.mockito.Mockito.mock(net.minecraft.network.Connection.class));
        call(autoClient, "moveNearTarget", new Class<?>[]{SESSION}, autoSession);
        assertEquals(-60.0D, ((PositionMoveRotation) field(autoSession, "position")).position().y, 0.0001D);

        Object transferOptions = parse("--require-transfer");
        LoomRealPlayerClient transferClient = client(transferOptions);
        Object transferSession = session(transferOptions, 1);
        setField(transferSession, "position", new PositionMoveRotation(
                new Vec3(10.5D, -60.0D, 12.5D), Vec3.ZERO, 0.0F, 0.0F));
        setField(transferSession, "connection", org.mockito.Mockito.mock(net.minecraft.network.Connection.class));
        call(transferClient, "moveNearTarget", new Class<?>[]{SESSION}, transferSession);
        assertEquals(64.0D, ((PositionMoveRotation) field(transferSession, "position")).position().y, 0.0001D);
    }

    @Test
    void joinedAttemptIsRecognizedAsAnEstablishedSession() throws Exception {
        Object options = parse("--auto-reconnect");
        Object session = autoSession(options, 2);
        setField(session, "joined", true);
        assertTrue((Boolean) call(LoomRealPlayerClient.class, "isJoinedAttempt", new Class<?>[]{SESSION}, session));
        Object notJoined = autoSession(options, 2);
        assertFalse((Boolean) call(LoomRealPlayerClient.class, "isJoinedAttempt", new Class<?>[]{SESSION}, notJoined));
        assertFalse((Boolean) call(LoomRealPlayerClient.class, "isJoinedAttempt", new Class<?>[]{SESSION}, (Object) null));
    }

    @Test
    void acceptDimensionChangesIsOptInAndCompatibleWithOtherModes() throws Exception {
        Object defaults = parse("--require-transfer");
        assertFalse((Boolean) call(defaults, "acceptDimensionChanges"));
        Object flagged = parse("--accept-dimension-changes", "--require-transfer");
        assertTrue((Boolean) call(flagged, "acceptDimensionChanges"));
        Object auto = parse("--accept-dimension-changes", "--auto-reconnect");
        assertTrue((Boolean) call(auto, "acceptDimensionChanges"));
        assertNotNull(call(auto, "autoReconnect"));
    }

    @Test
    void loginCapturesSpawnDimension() throws Exception {
        ResourceKey<Level> nether = ResourceKey.create(Registries.DIMENSION, Identifier.withDefaultNamespace("the_nether"));
        CommonPlayerSpawnInfo spawnInfo = spawnInfo(nether);
        ClientboundLoginPacket login = new ClientboundLoginPacket(1, false, Set.of(nether), 20, 2, 2, false, true,
                false, spawnInfo, false, false);
        Object options = parse();
        LoomRealPlayerClient client = client(options);
        Object session = autoSession(options, 2);
        call(client, "handleGame", new Class<?>[]{SESSION, String.class, Object[].class}, session, "handleLogin",
                new Object[]{login});
        assertSame(nether, field(session, "dimension"));
        assertEquals(GameType.CREATIVE, field(session, "gameType"));
    }

    @Test
    void respawnAndPostJoinTeleportRequireAcceptDimensionChanges() throws Exception {
        ResourceKey<Level> overworld = ResourceKey.create(Registries.DIMENSION, Identifier.withDefaultNamespace("overworld"));
        ResourceKey<Level> nether = ResourceKey.create(Registries.DIMENSION, Identifier.withDefaultNamespace("the_nether"));
        ClientboundRespawnPacket respawn = new ClientboundRespawnPacket(spawnInfo(nether), (byte) 0);
        ClientboundPlayerPositionPacket position = new ClientboundPlayerPositionPacket(7,
                new PositionMoveRotation(new Vec3(1.5D, 64.0D, 2.5D), Vec3.ZERO, 0.0F, 0.0F), Set.of());

        Object offOptions = parse("--require-transfer");
        LoomRealPlayerClient offClient = client(offOptions);
        Object offSession = autoSession(offOptions, 2);
        ((CountDownLatch) field(offSession, "initialTeleport")).countDown();
        setField(offSession, "dimension", overworld);
        setField(offSession, "connection", org.mockito.Mockito.mock(net.minecraft.network.Connection.class));
        call(offClient, "handleGame", new Class<?>[]{SESSION, String.class, Object[].class}, offSession,
                "handleRespawn", new Object[]{respawn});
        assertSame(overworld, field(offSession, "dimension"));
        assertFalse((Boolean) field(offSession, "respawnPending"));
        call(offClient, "handleGame", new Class<?>[]{SESSION, String.class, Object[].class}, offSession,
                "handleMovePlayer", new Object[]{position});
        Object offFailure = ((AtomicReference<?>) field(offClient, "failure")).get();
        assertNotNull(offFailure);
        assertTrue(((Throwable) offFailure).getMessage().contains("position correction"));

        Object onOptions = parse("--accept-dimension-changes");
        LoomRealPlayerClient onClient = client(onOptions);
        Object onSession = autoSession(onOptions, 2);
        ((CountDownLatch) field(onSession, "initialTeleport")).countDown();
        setField(onSession, "dimension", overworld);
        net.minecraft.network.Connection connection = org.mockito.Mockito.mock(net.minecraft.network.Connection.class);
        setField(onSession, "connection", connection);
        call(onClient, "handleGame", new Class<?>[]{SESSION, String.class, Object[].class}, onSession,
                "handleRespawn", new Object[]{respawn});
        assertSame(nether, field(onSession, "dimension"));
        assertTrue((Boolean) field(onSession, "respawnPending"));
        call(onClient, "handleGame", new Class<?>[]{SESSION, String.class, Object[].class}, onSession,
                "handleMovePlayer", new Object[]{position});
        assertNull(((AtomicReference<?>) field(onClient, "failure")).get());
        assertFalse((Boolean) field(onSession, "respawnPending"));
        PositionMoveRotation actual = (PositionMoveRotation) field(onSession, "position");
        assertEquals(1.5D, actual.position().x, 0.0001D);
        assertEquals(64.0D, actual.position().y, 0.0001D);
        assertEquals(2.5D, actual.position().z, 0.0001D);
        org.mockito.Mockito.verify(connection).send(
                org.mockito.ArgumentMatchers.any(ServerboundAcceptTeleportationPacket.class));
    }

    private static CommonPlayerSpawnInfo spawnInfo(ResourceKey<Level> dimension) {
        return new CommonPlayerSpawnInfo(null, dimension, 0L, GameType.CREATIVE, Optional.empty(), false, false,
                Optional.empty(), 0, 0);
    }

    private static Object parse(String... extra) throws Exception {
        List<String> arguments = new ArrayList<>(List.of(
                "127.0.0.1", "25565", "RecoveryBot", "1.0", "64.0", "2.0", "3", "65", "4"));
        arguments.addAll(List.of(extra));
        return call(OPTIONS, "parse", new Class<?>[]{String[].class}, (Object) arguments.toArray(String[]::new));
    }

    private static Object parseWithPort(int port, String... extra) throws Exception {
        List<String> arguments = new ArrayList<>(List.of(
                "127.0.0.1", String.valueOf(port), "RecoveryBot", "1.0", "64.0", "2.0", "3", "65", "4"));
        arguments.addAll(List.of(extra));
        return call(OPTIONS, "parse", new Class<?>[]{String[].class}, (Object) arguments.toArray(String[]::new));
    }

    private static LoomRealPlayerClient client(Object options) throws Exception {
        Constructor<LoomRealPlayerClient> constructor = LoomRealPlayerClient.class.getDeclaredConstructor(OPTIONS);
        constructor.setAccessible(true);
        try {
            return constructor.newInstance(options);
        } catch (InvocationTargetException exception) {
            throw cause(exception);
        }
    }

    private static Object autoSession(Object options, int id) throws Exception {
        Object plan = call(SESSION_PLAN, "initial", new Class<?>[]{OPTIONS}, options);
        return newInstance(SESSION, new Class<?>[]{int.class, SESSION_PLAN, String.class, int.class, InetSocketAddress.class},
                id, plan, "127.0.0.1", 25565, InetSocketAddress.createUnresolved("127.0.0.1", 25565));
    }

    private static Object session(Object options, int id) throws Exception {
        Object transfer = call(options, "transfer");
        Object plan = call(SESSION_PLAN, "afterTransfer", new Class<?>[]{OPTIONS, TRANSFER_OPTIONS}, options, transfer);
        return newInstance(SESSION, new Class<?>[]{int.class, SESSION_PLAN, String.class, int.class, InetSocketAddress.class},
                id, plan, "127.0.0.1", 25565, InetSocketAddress.createUnresolved("127.0.0.1", 25565));
    }

    private static Object session(Object options, int id, int cycle) throws Exception {
        Object transfer = call(options, "transfer");
        Object plan = cycle == 0
                ? call(SESSION_PLAN, "initial", new Class<?>[]{OPTIONS}, options)
                : call(SESSION_PLAN, "afterTransfer", new Class<?>[]{OPTIONS, TRANSFER_OPTIONS, int.class},
                        options, transfer, cycle);
        return newInstance(SESSION,
                new Class<?>[]{int.class, SESSION_PLAN, String.class, int.class, InetSocketAddress.class, int.class},
                id, plan, "127.0.0.1", 25565, InetSocketAddress.createUnresolved("127.0.0.1", 25565), cycle);
    }

    @SuppressWarnings("unchecked")
    private static LinkedBlockingQueue<Object> events(LoomRealPlayerClient client) throws Exception {
        return (LinkedBlockingQueue<Object>) field(client, "events");
    }

    private static Object call(Object target, String name) throws Exception {
        return call(target, name, new Class<?>[0]);
    }

    private static Object call(Object target, String name, Class<?>[] signature, Object... arguments) throws Exception {
        Class<?> type = target instanceof Class<?> nested ? nested : target.getClass();
        Method method = type.getDeclaredMethod(name, signature);
        method.setAccessible(true);
        try {
            return method.invoke(target instanceof Class<?> ? null : target, arguments);
        } catch (InvocationTargetException exception) {
            throw cause(exception);
        }
    }

    private static Object newInstance(Class<?> type, Class<?>[] signature, Object... arguments) throws Exception {
        Constructor<?> constructor = type.getDeclaredConstructor(signature);
        constructor.setAccessible(true);
        try {
            return constructor.newInstance(arguments);
        } catch (InvocationTargetException exception) {
            throw cause(exception);
        }
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target instanceof LoomRealPlayerClient
                ? LoomRealPlayerClient.class.getDeclaredField(name) : target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Exception cause(InvocationTargetException exception) throws Exception {
        Throwable cause = exception.getCause();
        if (cause instanceof Exception nested) {
            return nested;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return exception;
    }

    private static Class<?> nested(String name) {
        try {
            return Class.forName(PREFIX + name);
        } catch (ClassNotFoundException exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }
}

/** The Gradle test task discovers only same-file suites. */
@Suite
@SelectClasses(LoomRealPlayerClientTest.class)
final class LoomRealPlayerClientTestSuite {
}
