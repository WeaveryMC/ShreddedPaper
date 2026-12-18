package io.multipaper.shreddedpaper.loom;

import net.minecraft.network.protocol.common.ClientboundTransferPacket;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    private static Object parse(String... extra) throws Exception {
        List<String> arguments = new ArrayList<>(List.of(
                "127.0.0.1", "25565", "RecoveryBot", "1.0", "64.0", "2.0", "3", "65", "4"));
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
