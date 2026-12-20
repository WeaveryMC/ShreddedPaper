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
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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
        // Per-key locking in LoomWorldStoreOnline serializes same-key writers; this test only
        // fixes the committer's defense-in-depth drain rule.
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

    private static long commitOne(WorldStoreClient client, long previous, byte[] payload) throws IOException {
        return LoomWorldStoreBatchCommitter.commit(client, REGION, EPOCH, 8, 8, TYPE,
                UUID.randomUUID(), previous, payload, 8, 0L);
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
