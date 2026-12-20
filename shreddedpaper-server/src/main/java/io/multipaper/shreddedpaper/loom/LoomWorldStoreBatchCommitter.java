package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Minimal per-Region group commit for online WorldStore chunk writes.
 *
 * <p>The caller holds a hash-stripe lock (shared by many chunk keys), so a lane normally never
 * contains two pending writes for the same (chunk, type); drain also rejects duplicates as a
 * defense-in-depth rule. Entries are grouped only when world/Region/epoch and the WorldStoreClient
 * instance match. A leader collects entries for at most one batch window, sends one CommitBatch
 * (up to 64 entries / 4 MiB, one bbolt transaction and fsync), checks the receipt count, and
 * completes each waiter. The leader then releases leadership and hands remaining entries to a
 * waiting caller instead of holding the caller's stripe lock and Region read fence across multiple
 * batches. Failures stay fail-closed: FAILED_PRECONDITION discards stale writes; ABORTED is handed
 * back to each caller for the existing single-chunk conflict-recovery path; UNAVAILABLE is retried
 * once with the same operation IDs (idempotent); every other result, any Error during batch
 * construction/execution, and any unexpected leader failure completes every affected waiter with
 * an IOException and clears the lane.</p>
 */
final class LoomWorldStoreBatchCommitter {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int MAX_BATCH_ENTRIES = 64;
    static final int MAX_BATCH_PAYLOAD_BYTES = 4 * 1024 * 1024;
    static final int MAX_BATCH_ATTEMPTS = 5;
    static final int DEFAULT_BATCH_ATTEMPTS = 2;
    private static final long STATS_LOG_INTERVAL = 256L;
    private static final ConcurrentHashMap<BatchKey, BatchLane> LANES = new ConcurrentHashMap<>();
    private static volatile Error batchAssemblyFailureForTesting;
    private static final AtomicLong BATCHES = new AtomicLong();
    private static final AtomicLong ENTRIES = new AtomicLong();
    private static final AtomicLong SINGLE_ENTRY_BATCHES = new AtomicLong();
    private static final AtomicLong MULTI_ENTRY_BATCHES = new AtomicLong();
    private static final AtomicLong PAYLOAD_BYTES = new AtomicLong();
    private static final AtomicLong MAX_BATCH_ENTRIES_OBSERVED = new AtomicLong();
    private static final AtomicLong UNAVAILABLE_RETRIES = new AtomicLong();
    private static final AtomicLong DEADLINE_RETRIES = new AtomicLong();
    private static final AtomicLong STALE_BATCHES = new AtomicLong();
    private static final AtomicLong ABORTED_BATCHES = new AtomicLong();
    private static final AtomicLong FAILED_BATCHES = new AtomicLong();

    private LoomWorldStoreBatchCommitter() {
    }

    static long commit(WorldStoreClient client, RegionId regionId, long epoch, int chunkX, int chunkZ,
                       WorldStoreClient.ChunkType type, UUID operationId, long previousSequence,
                       byte[] payload, int maxEntries, long windowNanos) throws IOException {
        return commit(client, regionId, epoch, chunkX, chunkZ, type, operationId, previousSequence,
                payload, maxEntries, windowNanos, DEFAULT_BATCH_ATTEMPTS);
    }

    static long commit(WorldStoreClient client, RegionId regionId, long epoch, int chunkX, int chunkZ,
                       WorldStoreClient.ChunkType type, UUID operationId, long previousSequence,
                       byte[] payload, int maxEntries, long windowNanos, int maxAttempts) throws IOException {
        if (client == null || regionId == null || epoch <= 0L || type == null || operationId == null
                || payload == null || payload.length == 0 || payload.length > MAX_BATCH_PAYLOAD_BYTES
                || maxEntries < 1 || maxEntries > MAX_BATCH_ENTRIES || windowNanos < 0L
                || maxAttempts < 1 || maxAttempts > MAX_BATCH_ATTEMPTS) {
            throw new IllegalArgumentException("invalid WorldStore batch entry or options");
        }
        PendingWrite entry = new PendingWrite(client, chunkX, chunkZ, type, operationId, previousSequence, payload);
        BatchKey key = new BatchKey(regionId, epoch);
        BatchLane lane;
        while (true) {
            lane = LANES.computeIfAbsent(key, ignored -> new BatchLane());
            synchronized (lane) {
                if (lane.retired) {
                    continue;
                }
                lane.pending.addLast(entry);
                // Wake a leader in its collection window, or waiters checking a released
                // leadership slot. New entries still wait for their own future completion.
                lane.notifyAll();
                break;
            }
        }
        boolean leader = false;
        while (true) {
            synchronized (lane) {
                if (entry.result.isDone()) {
                    break;
                }
                if (lane.retired) {
                    // A leader completes drained waiters before retiring; await() reports the
                    // completed result (or blocks only until the in-flight batch completes).
                    break;
                }
                // Only the owner of the head entry may lead. This guarantees the leader's
                // own entry is part of its single batch, so no waiter can be stranded after
                // the leader returns to await() while its entry is still queued.
                if (!lane.leaderActive && lane.pending.peekFirst() == entry) {
                    lane.leaderActive = true;
                    leader = true;
                    break;
                }
                try {
                    lane.wait();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    if (lane.pending.remove(entry)) {
                        entry.result.completeExceptionally(new IOException(
                                "interrupted while waiting for WorldStore batch commit", exception));
                        retireIfIdle(lane, key);
                        // Removing a head entry promotes the next entry's owner. Wake all
                        // waiters so the new head owner can take the leadership slot.
                        lane.notifyAll();
                    }
                    break;
                }
            }
        }
        if (leader) {
            runLeaderOnce(lane, key, maxEntries, windowNanos, maxAttempts);
        }
        return await(entry);
    }

    /**
     * Processes at most one batch, then either retires the lane or wakes another waiting caller
     * to take over. This bounds how long one caller holds its stripe lock and Region read fence.
     */
    private static void runLeaderOnce(BatchLane lane, BatchKey key, int maxEntries, long windowNanos,
                                      int maxAttempts) {
        List<PendingWrite> batch = null;
        boolean completedNormally = false;
        try {
            synchronized (lane) {
                if (!lane.pending.isEmpty()) {
                    waitForWindow(lane, maxEntries, windowNanos);
                    // Build the batch without mutating the queue first: an allocation/Error
                    // during draining leaves every entry in lane.pending for the handler below.
                    batch = drain(lane.pending, maxEntries);
                    for (int i = 0; i < batch.size(); i++) {
                        lane.pending.removeFirst();
                    }
                }
            }
            if (batch != null && !batch.isEmpty()) {
                executeBatch(key, batch, maxAttempts);
            }
            completedNormally = true;
        } catch (Throwable failure) {
            IOException error = new IOException("WorldStore batch committer failed", failure);
            if (batch != null) {
                completeAll(batch, error);
            }
            synchronized (lane) {
                // Complete the remaining queue in place without allocating a copy; an Error
                // (for example OOM during batch assembly) must not leave any waiter pending.
                for (PendingWrite entry : lane.pending) {
                    entry.result.completeExceptionally(error);
                }
                lane.pending.clear();
                lane.leaderActive = false;
                lane.retired = true;
                LANES.remove(key, lane);
                lane.notifyAll();
            }
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException("WorldStore batch committer failed", failure);
        } finally {
            if (completedNormally) {
                relinquish(lane, key);
            }
        }
    }

    private static void relinquish(BatchLane lane, BatchKey key) {
        synchronized (lane) {
            lane.leaderActive = false;
            if (lane.pending.isEmpty()) {
                lane.retired = true;
                LANES.remove(key, lane);
            }
            lane.notifyAll();
        }
    }

    /** Caller must hold the lane monitor. */
    private static void retireIfIdle(BatchLane lane, BatchKey key) {
        if (lane.pending.isEmpty() && !lane.leaderActive) {
            lane.retired = true;
            LANES.remove(key, lane);
            lane.notifyAll();
        }
    }

    private static void waitForWindow(BatchLane lane, int maxEntries, long windowNanos) {
        if (windowNanos <= 0L || lane.pending.size() >= maxEntries) {
            return;
        }
        long deadline = System.nanoTime() + windowNanos;
        while (lane.pending.size() < maxEntries) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return;
            }
            try {
                lane.wait(TimeUnit.NANOSECONDS.toMillis(remaining), (int) (remaining % 1_000_000L));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** Reads a candidate prefix without changing the queue; the leader removes it only after success. */
    private static List<PendingWrite> drain(ArrayDeque<PendingWrite> pending, int maxEntries) {
        List<PendingWrite> batch = new ArrayList<>(Math.min(maxEntries, pending.size()));
        WorldStoreClient batchClient = null;
        Set<ChunkKey> seen = new HashSet<>();
        int payloadBytes = 0;
        for (PendingWrite candidate : pending) {
            if (batch.size() >= maxEntries) {
                break;
            }
            if (batchClient == null) {
                batchClient = candidate.client;
            }
            if (candidate.client != batchClient) {
                break;
            }
            if (!seen.add(new ChunkKey(candidate.chunkX, candidate.chunkZ, candidate.type))) {
                break;
            }
            if (!batch.isEmpty() && payloadBytes + candidate.payload.length > MAX_BATCH_PAYLOAD_BYTES) {
                break;
            }
            batch.add(candidate);
            payloadBytes += candidate.payload.length;
            if (payloadBytes >= MAX_BATCH_PAYLOAD_BYTES) {
                break;
            }
        }
        return batch;
    }

    private static void executeBatch(BatchKey key, List<PendingWrite> batch, int maxAttempts) {
        BatchOutcome outcome = BatchOutcome.FAILED;
        try {
            if (batchAssemblyFailureForTesting != null) {
                throw batchAssemblyFailureForTesting;
            }
            // Batch assembly (including BatchWrite payload copies) is inside this try so an
            // Error/OOM here still completes every waiter of the already-drained batch.
            PendingWrite first = batch.get(0);
            List<WorldStoreClient.BatchWrite> writes = new ArrayList<>(batch.size());
            int payloadBytes = 0;
            for (PendingWrite entry : batch) {
                writes.add(new WorldStoreClient.BatchWrite(entry.chunkX, entry.chunkZ, entry.type, entry.operationId,
                        entry.previousSequence, entry.payload));
                payloadBytes += entry.payload.length;
            }
            WorldStoreClient client = first.client;
            int attempt = 1;
            List<Long> sequences;
            while (true) {
                try {
                    sequences = client.commitBatch(key.regionId, key.epoch, writes);
                    break;
                } catch (StatusRuntimeException exception) {
                    Status.Code code = exception.getStatus().getCode();
                    if (code == Status.Code.FAILED_PRECONDITION) {
                        outcome = BatchOutcome.STALE;
                        completeAll(batch, new LoomEpochTable.StaleWriteException(
                                "shared authority rejected stale online WorldStore batch epoch " + key.epoch
                                        + " region " + key.regionId + ": " + exception.getStatus()));
                        return;
                    }
                    if (code == Status.Code.ABORTED) {
                        outcome = BatchOutcome.ABORTED;
                        completeAll(batch, new RetryIndividuallyException(
                                "WorldStore batch conflicted for region " + key.regionId + ": "
                                        + exception.getStatus()));
                        return;
                    }
                    if ((code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED)
                            && attempt < maxAttempts) {
                        if (code == Status.Code.UNAVAILABLE) {
                            UNAVAILABLE_RETRIES.incrementAndGet();
                        } else {
                            DEADLINE_RETRIES.incrementAndGet();
                        }
                        LOGGER.warn("LOOM_WORLDSTORE_ONLINE_BATCH_RETRY world={} region={},{} epoch={} entries={}"
                                        + " code={} nextAttempt={}/{}",
                                key.regionId.world(), key.regionId.x(), key.regionId.z(), key.epoch, batch.size(),
                                code, attempt + 1, maxAttempts);
                        attempt++;
                        // The same writes (operation IDs, previous sequences and payloads) are
                        // reused; CommitBatch is idempotent for an already-committed operation.
                        continue;
                    }
                    completeAll(batch, new IOException("WorldStore batch commit failed: " + code, exception));
                    return;
                } catch (RuntimeException exception) {
                    completeAll(batch, new IOException("WorldStore batch commit failed", exception));
                    return;
                }
            }
            if (sequences == null || sequences.size() != batch.size()) {
                completeAll(batch, new IOException("WorldStore batch returned an unexpected receipt count"));
                return;
            }
            for (int i = 0; i < batch.size(); i++) {
                batch.get(i).result.complete(sequences.get(i));
            }
            outcome = BatchOutcome.SUCCESS;
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED world={} region={},{} epoch={} entries={} bytes={}",
                    key.regionId.world(), key.regionId.x(), key.regionId.z(), key.epoch, batch.size(), payloadBytes);
        } catch (Throwable failure) {
            completeAll(batch, failure instanceof IOException io ? io
                    : new IOException("WorldStore batch commit failed", failure));
            if (failure instanceof Error fatal) {
                throw fatal;
            }
        } finally {
            long bytes = 0L;
            for (PendingWrite entry : batch) {
                bytes += entry.payload.length;
            }
            recordBatchOutcome(batch.size(), bytes, outcome);
        }
    }

    private static void recordBatchOutcome(int entries, long payloadBytes, BatchOutcome outcome) {
        long batchCount = BATCHES.incrementAndGet();
        ENTRIES.addAndGet(entries);
        PAYLOAD_BYTES.addAndGet(payloadBytes);
        if (entries <= 1) {
            SINGLE_ENTRY_BATCHES.incrementAndGet();
        } else {
            MULTI_ENTRY_BATCHES.incrementAndGet();
        }
        MAX_BATCH_ENTRIES_OBSERVED.accumulateAndGet(entries, (left, right) -> Math.max(left, right));
        switch (outcome) {
            case STALE -> STALE_BATCHES.incrementAndGet();
            case ABORTED -> ABORTED_BATCHES.incrementAndGet();
            case FAILED -> FAILED_BATCHES.incrementAndGet();
            case SUCCESS -> {
            }
        }
        if (batchCount % STATS_LOG_INTERVAL == 0L) {
            logSummary("periodic");
        }
    }

    static BatchStats stats() {
        return new BatchStats(BATCHES.get(), ENTRIES.get(), SINGLE_ENTRY_BATCHES.get(), MULTI_ENTRY_BATCHES.get(),
                PAYLOAD_BYTES.get(), MAX_BATCH_ENTRIES_OBSERVED.get(), UNAVAILABLE_RETRIES.get(),
                DEADLINE_RETRIES.get(), STALE_BATCHES.get(), ABORTED_BATCHES.get(), FAILED_BATCHES.get());
    }

    static void resetStatsForTesting() {
        BATCHES.set(0L);
        ENTRIES.set(0L);
        SINGLE_ENTRY_BATCHES.set(0L);
        MULTI_ENTRY_BATCHES.set(0L);
        PAYLOAD_BYTES.set(0L);
        MAX_BATCH_ENTRIES_OBSERVED.set(0L);
        UNAVAILABLE_RETRIES.set(0L);
        DEADLINE_RETRIES.set(0L);
        STALE_BATCHES.set(0L);
        ABORTED_BATCHES.set(0L);
        FAILED_BATCHES.set(0L);
    }

    static void logSummary(String reason) {
        BatchStats stats = stats();
        if (stats.batches() == 0L) {
            return;
        }
        LOGGER.info("LOOM_WORLDSTORE_ONLINE_BATCH_STATS reason={} batches={} entries={} avgEntries={} single={}"
                        + " multi={} maxEntries={} payloadBytes={} unavailableRetries={} deadlineRetries={}"
                        + " staleBatches={} abortedBatches={} failedBatches={}",
                reason, stats.batches(), stats.entries(), String.format(Locale.ROOT, "%.3f", stats.averageEntries()),
                stats.singleEntryBatches(), stats.multiEntryBatches(), stats.maxBatchEntries(), stats.payloadBytes(),
                stats.unavailableRetries(), stats.deadlineRetries(), stats.staleBatches(), stats.abortedBatches(),
                stats.failedBatches());
    }

    private enum BatchOutcome {
        SUCCESS, STALE, ABORTED, FAILED
    }

    record BatchStats(long batches, long entries, long singleEntryBatches, long multiEntryBatches, long payloadBytes,
                      long maxBatchEntries, long unavailableRetries, long deadlineRetries, long staleBatches,
                      long abortedBatches, long failedBatches) {
        double averageEntries() {
            return this.batches == 0L ? 0.0D : (double) this.entries / (double) this.batches;
        }
    }

    /** Test-only fault injection for the batch assembly phase; production leaves this null. */
    static void failBatchAssemblyForTesting(Error failure) {
        batchAssemblyFailureForTesting = failure;
    }

    static void clearBatchAssemblyFailureForTesting() {
        batchAssemblyFailureForTesting = null;
    }

    private static void completeAll(List<PendingWrite> batch, Throwable failure) {
        for (PendingWrite entry : batch) {
            entry.result.completeExceptionally(failure);
        }
    }

    private static long await(PendingWrite entry) throws IOException {
        try {
            return entry.result.get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting for WorldStore batch commit", exception);
        } catch (ExecutionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof LoomEpochTable.StaleWriteException stale) {
                throw stale;
            }
            if (cause instanceof RetryIndividuallyException retry) {
                throw retry;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IOException("WorldStore batch commit failed", cause);
        } catch (CancellationException exception) {
            throw new IOException("WorldStore batch commit was cancelled", exception);
        }
    }

    /** Signals that the whole atomic batch rolled back and each caller must retry alone. */
    static final class RetryIndividuallyException extends RuntimeException {
        RetryIndividuallyException(String message) {
            super(message);
        }
    }

    private record BatchKey(RegionId regionId, long epoch) {
    }

    private record ChunkKey(int chunkX, int chunkZ, WorldStoreClient.ChunkType type) {
    }

    private static final class PendingWrite {
        private final WorldStoreClient client;
        private final int chunkX;
        private final int chunkZ;
        private final WorldStoreClient.ChunkType type;
        private final UUID operationId;
        private final long previousSequence;
        private final byte[] payload;
        private final CompletableFuture<Long> result = new CompletableFuture<>();

        private PendingWrite(WorldStoreClient client, int chunkX, int chunkZ, WorldStoreClient.ChunkType type,
                             UUID operationId, long previousSequence, byte[] payload) {
            this.client = client;
            this.chunkX = chunkX;
            this.chunkZ = chunkZ;
            this.type = type;
            this.operationId = operationId;
            this.previousSequence = previousSequence;
            // The online commit path owns this freshly encoded array and never mutates it after
            // enqueueing. WorldStoreClient.BatchWrite takes its own copy before the RPC, so an
            // additional clone here would only increase peak memory for 4 MiB payloads.
            this.payload = payload;
        }
    }

    private static final class BatchLane {
        private final ArrayDeque<PendingWrite> pending = new ArrayDeque<>();
        private boolean leaderActive;
        private boolean retired;
    }
}
