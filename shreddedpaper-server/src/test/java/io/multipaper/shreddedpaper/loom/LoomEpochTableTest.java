package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomEpochTableTest {
    @Test
    void rejectsUntaggedAndTaggedWritesAfterActivation() {
        LoomEpochTable table = new LoomEpochTable();
        table.require("world", 0, 0, 0);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 0, 0, 1));
        table.activate("world", 0, 0, 1);
        table.require("world", 0, 0, 1);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 0, 0, 0));
        table.activate("world", 0, 0, 2);
        table.require("world", 0, 0, 2);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 0, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> table.activate("world", 0, 0, 1));
        assertEquals(2, table.current("world", 0, 0));
    }

    @Test
    void keepsRegionsIndependent() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 4);
        table.require("world", 1, 0, 0);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 1, 0, 4));
        table.activate("world", 0, 0, 5);
        assertEquals(5, table.current("world", 0, 0));
    }

    @Test
    void concurrentActivationNeverMovesAnEpochBackwards() throws Exception {
        LoomEpochTable table = new LoomEpochTable();
        int workers = 12;
        int attempts = 200;
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Throwable> failures = new ArrayList<>();
        for (int i = 0; i < workers; i++) {
            final int worker = i;
            executor.execute(() -> {
                try {
                    start.await();
                    for (int attempt = 0; attempt < attempts; attempt++) {
                        long epoch = 1 + ((worker + attempt) % attempts);
                        try {
                            table.activate("world", 0, 0, epoch);
                        } catch (IllegalArgumentException ignored) {
                            // A lower racing epoch is expected to be rejected.
                        }
                    }
                } catch (Throwable throwable) {
                    synchronized (failures) {
                        failures.add(throwable);
                    }
                }
            });
        }
        start.countDown();
        executor.shutdown();
        if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
            executor.shutdownNow();
            throw new AssertionError("epoch test did not terminate");
        }
        if (!failures.isEmpty()) {
            throw new AssertionError(failures.toString());
        }
        assertEquals(attempts, table.current("world", 0, 0));
        table.require("world", 0, 0, attempts);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 0, 0, attempts - 1));
    }

    @Test
    void closingFailsClosedIncludingUntaggedWritesUntilReactivation() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 3);
        table.close("world", 0, 0);
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        // Both the old tagged write and an epoch-0 write captured before activation must fail
        // closed instead of reverting to local-only commits.
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.acquireRead("world", 0, 0, 3));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.acquireRead("world", 0, 0, 0));
        table.activate("world", 0, 0, 4);
        assertFalse(table.isClosed("world", 0, 0));
        try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 4)) {
            assertEquals(4, table.current("world", 0, 0));
        }
    }

    @Test
    void untaggedWritesAgainstAFencedRegionFailClosedWithoutBeingTreatedAsStale() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 2);
        assertThrows(LoomEpochTable.UnfencedWriteException.class, () -> table.acquireRead("world", 0, 0, 0));
        // A positive superseded epoch is still an ordinary stale discard.
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.acquireRead("world", 0, 0, 1));
        try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 2)) {
            assertEquals(2, table.current("world", 0, 0));
        }
    }

    @Test
    void installingTheFenceRequiresTheWriteFenceAndPublishesEpochAndAuthorizerTogether() throws Exception {
        LoomEpochTable table = new LoomEpochTable();
        CountDownLatch readHeld = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch installed = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.execute(() -> {
                try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 0)) {
                    readHeld.countDown();
                    try {
                        releaseRead.await();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertTrue(readHeld.await(5, TimeUnit.SECONDS));
            Future<Long> armed = executor.submit(() -> table.arm("world", 0, 0, 1, installed::countDown));
            // The write fence must wait for the in-flight epoch-0 commit.
            assertFalse(installed.await(150, TimeUnit.MILLISECONDS));
            assertFalse(table.isClosed("world", 0, 0));
            releaseRead.countDown();
            assertTrue(installed.await(5, TimeUnit.SECONDS));
            assertEquals(1, armed.get(5, TimeUnit.SECONDS));
            // Once the fence is armed, the epoch and the install are both visible.
            assertEquals(1, table.current("world", 0, 0));
            try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 1)) {
                assertEquals(1, table.current("world", 0, 0));
            }
            assertThrows(LoomEpochTable.UnfencedWriteException.class, () -> table.acquireRead("world", 0, 0, 0));
        } finally {
            releaseRead.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void closeRunsUninstallOnlyUnderTheRegionWriteFence() throws Exception {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 4);
        CountDownLatch readHeld = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch uninstalled = new CountDownLatch(1);
        AtomicBoolean observedClosedInsideUninstall = new AtomicBoolean();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.execute(() -> {
                try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 4)) {
                    readHeld.countDown();
                    try {
                        releaseRead.await();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertTrue(readHeld.await(5, TimeUnit.SECONDS));
            executor.execute(() -> table.close("world", 0, 0, () -> {
                observedClosedInsideUninstall.set(table.isClosed("world", 0, 0)
                        && table.current("world", 0, 0) == 0);
                uninstalled.countDown();
            }));
            // A positive-epoch commit still holds the read fence. Neither the close nor the
            // authorizer removal (modeled by the uninstall callback) may become visible yet.
            assertFalse(uninstalled.await(200, TimeUnit.MILLISECONDS));
            assertFalse(table.isClosed("world", 0, 0));
            assertEquals(4, table.current("world", 0, 0));
            releaseRead.countDown();
            assertTrue(uninstalled.await(5, TimeUnit.SECONDS));
            assertTrue(observedClosedInsideUninstall.get());
            assertTrue(table.isClosed("world", 0, 0));
            assertEquals(0, table.current("world", 0, 0));
            assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.acquireRead("world", 0, 0, 4));
        } finally {
            releaseRead.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void armRejectsBackwardsEpochBeforeRunningInstall() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 5);
        AtomicBoolean installed = new AtomicBoolean();
        assertThrows(IllegalArgumentException.class,
                () -> table.arm("world", 0, 0, 4, () -> installed.set(true)));
        assertFalse(installed.get());
        assertEquals(5, table.current("world", 0, 0));
        assertFalse(table.isClosed("world", 0, 0));
    }

    @Test
    void failedInstallLeavesTheEpochAndClosedMarkerUntouched() {
        LoomEpochTable table = new LoomEpochTable();
        table.close("world", 0, 0);
        assertThrows(IllegalStateException.class,
                () -> table.arm("world", 0, 0, 3, () -> {
                    throw new IllegalStateException("install failed");
                }));
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        table.arm("world", 0, 0, 3, () -> { });
        assertFalse(table.isClosed("world", 0, 0));
        assertEquals(3, table.current("world", 0, 0));
    }

    @Test
    void staleGenerationCannotReopenOrReplaceAfterClose() {
        LoomEpochTable table = new LoomEpochTable();
        assertEquals(0, table.generation("world", 0, 0));
        assertEquals(0, table.generation("world", 9, 9));
        table.activate("world", 0, 0, 5);
        long preCloseGeneration = table.generation("world", 0, 0);
        assertEquals(0, preCloseGeneration);

        table.close("world", 0, 0);
        assertEquals(1, table.generation("world", 0, 0));

        AtomicBoolean installed = new AtomicBoolean();
        assertThrows(LoomEpochTable.FenceGenerationException.class,
                () -> table.arm("world", 0, 0, 6, preCloseGeneration, () -> installed.set(true)));
        assertFalse(installed.get());
        assertEquals(0, table.current("world", 0, 0));
        assertTrue(table.isClosed("world", 0, 0));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.acquireRead("world", 0, 0, 6));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.require("world", 0, 0, 0));
    }

    @Test
    void currentGenerationAllowsIntentionalReopenAfterRepeatedClose() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 2);
        table.close("world", 0, 0);
        table.close("world", 0, 0);
        assertEquals(2, table.generation("world", 0, 0));

        AtomicBoolean installed = new AtomicBoolean();
        long reopenGeneration = table.generation("world", 0, 0);
        table.arm("world", 0, 0, 3, reopenGeneration, () -> installed.set(true));
        assertTrue(installed.get());
        assertFalse(table.isClosed("world", 0, 0));
        assertEquals(3, table.current("world", 0, 0));
        assertEquals(reopenGeneration, table.generation("world", 0, 0));
        try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 3)) {
            assertEquals(3, table.current("world", 0, 0));
        }

        // The pre-close generation stays stale even after the intentional reopen.
        assertThrows(LoomEpochTable.FenceGenerationException.class,
                () -> table.arm("world", 0, 0, 4, reopenGeneration - 1, () -> { }));
        assertEquals(3, table.current("world", 0, 0));
        assertFalse(table.isClosed("world", 0, 0));
    }

    @Test
    void closeIncrementsGenerationOnEveryCloseAndFailedUninstallKeepsTheRegionClosed() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 4);
        assertEquals(0, table.generation("world", 0, 0));

        table.close("world", 0, 0);
        assertEquals(1, table.generation("world", 0, 0));
        assertThrows(IllegalStateException.class, () -> table.close("world", 0, 0, () -> {
            throw new IllegalStateException("uninstall failed");
        }));
        assertEquals(2, table.generation("world", 0, 0));
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.require("world", 0, 0, 0));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.require("world", 0, 0, 4));

        // The failed close's generation is current; the earlier one cannot reopen the Region.
        assertThrows(LoomEpochTable.FenceGenerationException.class,
                () -> table.arm("world", 0, 0, 5, 1, () -> { }));
        table.arm("world", 0, 0, 5, 2, () -> { });
        assertFalse(table.isClosed("world", 0, 0));
        assertEquals(5, table.current("world", 0, 0));
    }

    @Test
    void requireRejectsClosedRegionIncludingEpochZero() {
        LoomEpochTable table = new LoomEpochTable();
        table.close("world", 0, 0);
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.require("world", 0, 0, 0));
        assertThrows(LoomEpochTable.RegionClosedException.class, () -> table.require("world", 0, 0, 3));

        table.arm("world", 0, 0, 1, table.generation("world", 0, 0), () -> { });
        table.require("world", 0, 0, 1);
    }

    @Test
    void generationIsReadableWithoutTheRegionWriteFence() throws Exception {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 1);
        CountDownLatch readHeld = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.execute(() -> {
                try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 1)) {
                    readHeld.countDown();
                    try {
                        releaseRead.await();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertTrue(readHeld.await(5, TimeUnit.SECONDS));
            executor.execute(() -> {
                try {
                    table.close("world", 0, 0);
                } finally {
                    closed.countDown();
                }
            });
            // The close is queued behind the read fence; generation() must not wait for it.
            assertEquals(0, table.generation("world", 0, 0));
            releaseRead.countDown();
            assertTrue(closed.await(5, TimeUnit.SECONDS));
            assertEquals(1, table.generation("world", 0, 0));
            assertTrue(table.isClosed("world", 0, 0));
        } finally {
            releaseRead.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void closeIfRequiresTheExpectedEpoch() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 3);
        AtomicBoolean uninstalled = new AtomicBoolean();

        assertFalse(table.closeIf("world", 0, 0, 2, null, () -> uninstalled.set(true)));
        assertEquals(3, table.current("world", 0, 0));
        assertFalse(table.isClosed("world", 0, 0));
        assertEquals(0, table.generation("world", 0, 0));
        assertFalse(uninstalled.get());

        assertThrows(IllegalArgumentException.class,
                () -> table.closeIf("world", 0, 0, 0, null, () -> uninstalled.set(true)));
        assertEquals(3, table.current("world", 0, 0));
        assertEquals(0, table.generation("world", 0, 0));

        assertTrue(table.closeIf("world", 0, 0, 3, null, () -> uninstalled.set(true)));
        assertTrue(uninstalled.get());
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        assertEquals(1, table.generation("world", 0, 0));
    }

    @Test
    void closeIfRequiresTheCondition() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 4);
        AtomicBoolean evaluated = new AtomicBoolean();
        AtomicBoolean uninstalled = new AtomicBoolean();

        assertFalse(table.closeIf("world", 0, 0, 4, () -> {
            evaluated.set(true);
            return false;
        }, () -> uninstalled.set(true)));
        assertTrue(evaluated.get());
        assertFalse(uninstalled.get());
        assertEquals(4, table.current("world", 0, 0));
        assertFalse(table.isClosed("world", 0, 0));
        assertEquals(0, table.generation("world", 0, 0));

        assertTrue(table.closeIf("world", 0, 0, 4, () -> true, () -> uninstalled.set(true)));
        assertTrue(uninstalled.get());
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        assertEquals(1, table.generation("world", 0, 0));
    }

    @Test
    void closeFailsFastWhenCallerHoldsTheRegionReadFence() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 2);
        try (LoomEpochTable.ReadFence ignored = table.acquireRead("world", 0, 0, 2)) {
            assertThrows(IllegalStateException.class, () -> table.close("world", 0, 0));
            assertThrows(IllegalStateException.class,
                    () -> table.closeIf("world", 0, 0, 2, null, () -> { }));
            assertEquals(2, table.current("world", 0, 0));
            assertFalse(table.isClosed("world", 0, 0));
            assertEquals(0, table.generation("world", 0, 0));
        }

        // Once the read fence is released the same close succeeds.
        assertTrue(table.closeIf("world", 0, 0, 2, null, null));
        assertTrue(table.isClosed("world", 0, 0));
        assertEquals(0, table.current("world", 0, 0));
        assertEquals(1, table.generation("world", 0, 0));
    }
}
