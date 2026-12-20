package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class LoomWorldStoreBatchCommitterTest {
    private static final RegionId REGION = new RegionId("minecraft:overworld", 1, 1);
    private static final WorldStoreClient.ChunkType TYPE = WorldStoreClient.ChunkType.CHUNK_DATA;
    private static final long EPOCH = 3L;
    private static final long WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

    @Test
    void concurrentEntriesAreGroupedIntoCommitBatches() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            batchSizes.add(writes.size());
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });

        int writers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            int chunkX = 8 + i;
            results.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, chunkX, 8, TYPE,
                        UUID.randomUUID(), 0L, payload(chunkX, 64), 8, WINDOW_NANOS);
            }));
        }
        start.countDown();
        for (Future<Long> result : results) {
            assertTrue(result.get(5, TimeUnit.SECONDS) > 0L);
        }
        pool.shutdownNow();

        verify(client, times(1)).commitBatch(any(RegionId.class), eq(EPOCH), anyList());
        assertEquals(List.of(writers), batchSizes, "all concurrent entries should share one batch");
    }

    @Test
    void duplicateChunkKeysAreSplitAcrossBatches() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            batchSizes.add(writes.size());
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            results.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, 8, 8, TYPE,
                        UUID.randomUUID(), 0L, payload(8, 64), 8, WINDOW_NANOS);
            }));
        }
        start.countDown();
        for (Future<Long> result : results) {
            assertTrue(result.get(5, TimeUnit.SECONDS) > 0L);
        }
        pool.shutdownNow();

        assertEquals(2, batchSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(batchSizes.stream().allMatch(size -> size == 1),
                "duplicate chunk keys must not share one batch: " + batchSizes);
        // LoomWorldStoreOnline's 256 hash-stripe locks serialize same-key writers; this test
        // only fixes the committer's defense-in-depth drain rule.
        verify(client, times(2)).commitBatch(any(RegionId.class), eq(EPOCH), anyList());
    }

    @Test
    void maxEntriesCapsEachBatch() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            batchSizes.add(writes.size());
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });

        int writers = 5;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            int chunkX = 8 + i;
            results.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, chunkX, 8, TYPE,
                        UUID.randomUUID(), 0L, payload(chunkX, 64), 2, WINDOW_NANOS);
            }));
        }
        start.countDown();
        for (Future<Long> result : results) {
            assertTrue(result.get(5, TimeUnit.SECONDS) > 0L);
        }
        pool.shutdownNow();

        assertEquals(writers, batchSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(batchSizes.stream().allMatch(size -> size <= 2), "batch exceeded max entries: " + batchSizes);
        assertTrue(batchSizes.size() >= 3, "5 entries with a 2-entry cap need at least 3 batches: " + batchSizes);
    }

    @Test
    void payloadLimitSplitsBatches() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            batchSizes.add(writes.size());
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });
        byte[] threeMib = new byte[3 * 1024 * 1024];

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            int chunkX = 8 + i;
            results.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, chunkX, 8, TYPE,
                        UUID.randomUUID(), 0L, threeMib, 8, WINDOW_NANOS);
            }));
        }
        start.countDown();
        for (Future<Long> result : results) {
            assertTrue(result.get(5, TimeUnit.SECONDS) > 0L);
        }
        pool.shutdownNow();

        assertEquals(2, batchSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(batchSizes.stream().allMatch(size -> size == 1),
                "4 MiB batch payload cap must split two 3 MiB entries: " + batchSizes);
    }

    @Test
    void staleBatchIsReportedAsStale() {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("not owner")));

        LoomEpochTable.StaleWriteException stale = assertThrows(LoomEpochTable.StaleWriteException.class,
                () -> commitOne(client, 0L, payload(8, 64)));
        assertTrue(stale.getMessage().contains("stale"));
    }

    @Test
    void abortedBatchRequestsIndividualRetry() {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("conflict")));

        assertThrows(LoomWorldStoreBatchCommitter.RetryIndividuallyException.class,
                () -> commitOne(client, 0L, payload(8, 64)));
    }

    @Test
    void unavailableBatchRetriesOnceWithTheSameOperationIds() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        List<List<WorldStoreClient.BatchWrite>> attempts = new ArrayList<>();
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            attempts.add(writes);
            if (attempts.size() == 1) {
                throw new StatusRuntimeException(Status.UNAVAILABLE.withDescription("connection error"));
            }
            return List.of(9L);
        });

        long sequence = commitOne(client, 0L, payload(8, 64));

        assertEquals(9L, sequence);
        assertEquals(2, attempts.size());
        assertEquals(attempts.get(0).get(0).operationId(), attempts.get(1).get(0).operationId());
        assertEquals(attempts.get(0).get(0).previousSequence(), attempts.get(1).get(0).previousSequence());
        assertArrayEquals(attempts.get(0).get(0).payload(), attempts.get(1).get(0).payload());
    }

    @Test
    void secondUnavailableBatchFailsAsUnconfirmedIOException() {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.UNAVAILABLE.withDescription("connection error")));

        assertThrows(IOException.class, () -> commitOne(client, 0L, payload(8, 64)));
        verify(client, times(2)).commitBatch(any(RegionId.class), eq(EPOCH), anyList());
    }

    @Test
    void leaderProcessesOneBatchAndRotatesToAnotherWaiter() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        Set<String> leaderThreads = ConcurrentHashMap.newKeySet();
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            batchSizes.add(writes.size());
            leaderThreads.add(Thread.currentThread().getName());
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });

        ExecutorService pool = Executors.newFixedThreadPool(3);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            int chunkX = 8 + i;
            results.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, chunkX, 8, TYPE,
                        UUID.randomUUID(), 0L, payload(chunkX, 64), 1, 0L);
            }));
        }
        start.countDown();
        for (Future<Long> result : results) {
            assertTrue(result.get(5, TimeUnit.SECONDS) > 0L);
        }
        pool.shutdownNow();

        assertEquals(3, batchSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(batchSizes.stream().allMatch(size -> size == 1), "maxEntries=1 must cap every batch: " + batchSizes);
        assertEquals(3, leaderThreads.size(), "leadership must rotate across waiters: " + leaderThreads);
        verify(client, times(3)).commitBatch(any(RegionId.class), eq(EPOCH), anyList());
    }

    @Test
    void multiWaiterStatusFailuresReachEveryCaller() throws Exception {
        for (Status.Code code : new Status.Code[]{Status.Code.FAILED_PRECONDITION, Status.Code.ABORTED,
                Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED, Status.Code.INVALID_ARGUMENT}) {
            WorldStoreClient client = mock(WorldStoreClient.class);
            when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                    .thenThrow(new StatusRuntimeException(Status.fromCode(code).withDescription("injected " + code)));
            List<Throwable> causes = runConcurrently(client, 2, 2);

            for (Throwable cause : causes) {
                assertNotNull(cause, "every waiter must fail for " + code);
                if (code == Status.Code.FAILED_PRECONDITION) {
                    assertInstanceOf(LoomEpochTable.StaleWriteException.class, cause, code.toString());
                } else if (code == Status.Code.ABORTED) {
                    assertInstanceOf(LoomWorldStoreBatchCommitter.RetryIndividuallyException.class, cause, code.toString());
                } else {
                    assertInstanceOf(IOException.class, cause, code.toString());
                }
            }
        }
    }

    @Test
    void receiptCountMismatchAndRuntimeFailuresAreFailClosed() {
        WorldStoreClient emptyReceipts = mock(WorldStoreClient.class);
        when(emptyReceipts.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenReturn(List.<Long>of());
        assertThrows(IOException.class, () -> commitOne(emptyReceipts, 0L, payload(8, 64)));

        WorldStoreClient badReceipt = mock(WorldStoreClient.class);
        when(badReceipt.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new IllegalStateException("malformed receipt"));
        assertThrows(IOException.class, () -> commitOne(badReceipt, 0L, payload(8, 64)));

        WorldStoreClient runtime = mock(WorldStoreClient.class);
        when(runtime.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new RuntimeException("unexpected client failure"));
        assertThrows(IOException.class, () -> commitOne(runtime, 0L, payload(8, 64)));
    }

    @Test
    void errorDuringBatchAssemblyCompletesInFlightWaitersAndReleasesLane() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenReturn(List.of(11L));
        List<Throwable> causes;
        try {
            LoomWorldStoreBatchCommitter.failBatchAssemblyForTesting(
                    new AssertionError("injected batch assembly error"));
            causes = runConcurrently(client, 2, 2);
        } finally {
            LoomWorldStoreBatchCommitter.clearBatchAssemblyFailureForTesting();
        }

        assertEquals(2, causes.size());
        assertTrue(causes.stream().allMatch(cause -> cause != null), "no waiter may remain blocked: " + causes);
        long errors = causes.stream().filter(cause -> cause instanceof AssertionError).count();
        long io = causes.stream().filter(cause -> cause instanceof IOException).count();
        assertEquals(2, errors + io, "unexpected waiter failures: " + causes);
        assertTrue(errors >= 1, "the leader caller should observe the injected Error");
        verify(client, never()).commitBatch(any(RegionId.class), eq(EPOCH), anyList());

        // The lane must be retired/cleaned so a later write can use a fresh lane and succeed.
        assertEquals(11L, commitOne(client, 0L, payload(8, 64)));
    }

    @Test
    void errorInsideBatchExecutionCompletesInFlightWaitersAndReleasesLane() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new AssertionError("injected leader error"));

        // Both futures must terminate within the timeout even though the leader throws an Error
        // after draining the batch; the other waiter must receive an IOException.
        List<Throwable> causes = runConcurrently(client, 2, 2);
        assertEquals(2, causes.size());
        assertTrue(causes.stream().allMatch(cause -> cause != null), "no waiter may remain blocked: " + causes);
        long errors = causes.stream().filter(cause -> cause instanceof AssertionError).count();
        long io = causes.stream().filter(cause -> cause instanceof IOException).count();
        assertEquals(2, errors + io, "unexpected waiter failures: " + causes);
        assertTrue(errors >= 1, "the leader caller should observe the injected Error");
        assertTrue(io >= 1 || errors == 2, "the other drained waiter must receive IOException: " + causes);

        // The lane must be retired/cleaned so a later write can create a fresh lane and succeed.
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenReturn(List.of(42L));
        assertEquals(42L, commitOne(client, 0L, payload(8, 64)));
    }

    private static List<Throwable> runConcurrently(WorldStoreClient client, int writers, int maxEntries) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> futures = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            int chunkX = 8 + i;
            futures.add(pool.submit(() -> {
                start.await();
                return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, chunkX, 8, TYPE,
                        UUID.randomUUID(), 0L, payload(chunkX, 64), maxEntries, WINDOW_NANOS);
            }));
        }
        start.countDown();
        List<Throwable> causes = new ArrayList<>();
        try {
            for (Future<Long> future : futures) {
                try {
                    future.get(5, TimeUnit.SECONDS);
                    causes.add(null);
                } catch (java.util.concurrent.ExecutionException exception) {
                    causes.add(exception.getCause());
                }
            }
        } finally {
            pool.shutdownNow();
        }
        return causes;
    }

    @Test
    void deadlineBatchRetriesOnceWithTheSameOperationIds() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        List<List<WorldStoreClient.BatchWrite>> attempts = new ArrayList<>();
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            attempts.add(writes);
            if (attempts.size() == 1) {
                throw new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("context deadline exceeded"));
            }
            return List.of(10L);
        });

        long sequence = commitOne(client, 0L, payload(8, 64));

        assertEquals(10L, sequence);
        assertEquals(2, attempts.size());
        assertEquals(attempts.get(0).get(0).operationId(), attempts.get(1).get(0).operationId());
        assertEquals(attempts.get(0).get(0).previousSequence(), attempts.get(1).get(0).previousSequence());
        assertArrayEquals(attempts.get(0).get(0).payload(), attempts.get(1).get(0).payload());
    }

    @Test
    void maxAttemptsControlsDeadlineRetryCount() {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("timeout")));

        assertThrows(IOException.class, () -> commitOne(client, 0L, payload(8, 64), 1));
        verify(client, times(1)).commitBatch(any(RegionId.class), eq(EPOCH), anyList());
    }

    @Test
    void batchStatsTrackEntriesSuccessRetriesAndFailures() throws Exception {
        LoomWorldStoreBatchCommitter.resetStatsForTesting();
        WorldStoreClient success = mock(WorldStoreClient.class);
        when(success.commitBatch(any(RegionId.class), eq(EPOCH), anyList())).thenReturn(List.of(5L));

        commitOne(success, 0L, payload(8, 64));
        LoomWorldStoreBatchCommitter.BatchStats stats = LoomWorldStoreBatchCommitter.stats();
        assertEquals(1L, stats.batches());
        assertEquals(1L, stats.entries());
        assertEquals(1L, stats.singleEntryBatches());
        assertEquals(0L, stats.multiEntryBatches());
        assertEquals(64L, stats.payloadBytes());
        assertEquals(1L, stats.maxBatchEntries());
        assertEquals(0L, stats.deadlineRetries());
        assertEquals(0L, stats.failedBatches());

        LoomWorldStoreBatchCommitter.resetStatsForTesting();
        WorldStoreClient deadline = mock(WorldStoreClient.class);
        when(deadline.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("timeout")))
                .thenReturn(List.of(6L));
        commitOne(deadline, 0L, payload(8, 64));
        stats = LoomWorldStoreBatchCommitter.stats();
        assertEquals(1L, stats.batches());
        assertEquals(1L, stats.entries());
        assertEquals(1L, stats.deadlineRetries());
        assertEquals(0L, stats.failedBatches());

        LoomWorldStoreBatchCommitter.resetStatsForTesting();
        WorldStoreClient stale = mock(WorldStoreClient.class);
        when(stale.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("stale")));
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> commitOne(stale, 0L, payload(8, 64)));
        stats = LoomWorldStoreBatchCommitter.stats();
        assertEquals(1L, stats.batches());
        assertEquals(1L, stats.staleBatches());
        assertEquals(0L, stats.failedBatches());

        LoomWorldStoreBatchCommitter.resetStatsForTesting();
        WorldStoreClient failed = mock(WorldStoreClient.class);
        when(failed.commitBatch(any(RegionId.class), eq(EPOCH), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("timeout")));
        assertThrows(IOException.class, () -> commitOne(failed, 0L, payload(8, 64), 1));
        stats = LoomWorldStoreBatchCommitter.stats();
        assertEquals(1L, stats.batches());
        assertEquals(1L, stats.failedBatches());
        assertEquals(1L, stats.singleEntryBatches());
    }

    private static long commitOne(WorldStoreClient client, long previous, byte[] payload) throws IOException {
        return commitOne(client, previous, payload, 2);
    }

    private static long commitOne(WorldStoreClient client, long previous, byte[] payload, int maxAttempts) throws IOException {
        return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, 8, 8, TYPE,
                UUID.randomUUID(), previous, payload, 8, 0L, maxAttempts);
    }

    private static byte[] payload(int marker, int size) {
        byte[] payload = new byte[size];
        payload[0] = (byte) marker;
        return payload;
    }
}

@Suite
@SelectClasses(LoomWorldStoreBatchCommitterTest.class)
final class LoomWorldStoreBatchCommitterTestSuite {
}
