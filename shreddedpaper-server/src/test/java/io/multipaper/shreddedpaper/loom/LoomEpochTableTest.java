package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
    void keepsRegionsIndependentAndSupportsRemoval() {
        LoomEpochTable table = new LoomEpochTable();
        table.activate("world", 0, 0, 4);
        table.require("world", 1, 0, 0);
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> table.require("world", 1, 0, 4));
        table.remove("world", 0, 0);
        table.require("world", 0, 0, 0);
        table.activate("world", 0, 0, 1);
        assertEquals(1, table.current("world", 0, 0));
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
}
