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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Minimal per-Region group commit for online WorldStore chunk writes.
 *
 * <p>The caller holds the per-chunk lock, so a lane never contains two pending writes for the
 * same (chunk, type). Entries are grouped only when world/Region/epoch and the WorldStoreClient
 * instance match. A leader sends one CommitBatch (up to 64 entries / 4 MiB, one bbolt transaction
 * and fsync), checks the receipt count, and completes each waiter. Failures stay fail-closed:
 * FAILED_PRECONDITION discards stale writes; ABORTED is handed back to each caller for the
 * existing single-chunk conflict-recovery path; UNAVAILABLE is retried once with the same
 * operation IDs (idempotent); every other result is an unconfirmed IOException.</p>
 */
final class LoomWorldStoreBatchCommitter {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int MAX_BATCH_ENTRIES = 64;
    static final int MAX_BATCH_PAYLOAD_BYTES = 4 * 1024 * 1024;
    private static final int MAX_TRANSPORT_ATTEMPTS = 2;
    private static final ConcurrentHashMap<BatchKey, BatchLane> LANES = new ConcurrentHashMap<>();

    private LoomWorldStoreBatchCommitter() {
    }

    static long commit(WorldStoreClient client, RegionId regionId, long epoch, int chunkX, int chunkZ,
                       WorldStoreClient.ChunkType type, UUID operationId, long previousSequence,
                       byte[] payload, int maxEntries, long windowNanos) throws IOException {
        if (client == null || regionId == null || epoch <= 0L || type == null || operationId == null
                || payload == null || payload.length == 0 || payload.length > MAX_BATCH_PAYLOAD_BYTES
                || maxEntries < 1 || maxEntries > MAX_BATCH_ENTRIES || windowNanos < 0L) {
            throw new IllegalArgumentException("invalid WorldStore batch entry or options");
        }
        PendingWrite entry = new PendingWrite(client, chunkX, chunkZ, type, operationId, previousSequence, payload);
        BatchKey key = new BatchKey(regionId, epoch);
        BatchLane lane;
        boolean leader = false;
        while (true) {
            lane = LANES.computeIfAbsent(key, ignored -> new BatchLane());
            synchronized (lane) {
                if (lane.retired) {
                    continue;
                }
                lane.pending.addLast(entry);
                if (!lane.leaderActive) {
                    lane.leaderActive = true;
                    leader = true;
                } else {
                    lane.notifyAll();
                }
                break;
            }
        }
        if (leader) {
            runLeader(lane, key, maxEntries, windowNanos);
        }
        return await(entry);
    }

    private static void runLeader(BatchLane lane, BatchKey key, int maxEntries, long windowNanos) {
        try {
            while (true) {
                List<PendingWrite> batch;
                synchronized (lane) {
                    if (lane.pending.isEmpty()) {
                        lane.leaderActive = false;
                        lane.retired = true;
                        LANES.remove(key, lane);
                        lane.notifyAll();
                        return;
                    }
                    waitForWindow(lane, maxEntries, windowNanos);
                    batch = drain(lane.pending, maxEntries);
                }
                executeBatch(key, batch);
            }
        } catch (Throwable failure) {
            List<PendingWrite> failed;
            synchronized (lane) {
                failed = new ArrayList<>(lane.pending);
                lane.pending.clear();
                lane.leaderActive = false;
                lane.retired = true;
                LANES.remove(key, lane);
                lane.notifyAll();
            }
            IOException error = new IOException("WorldStore batch committer failed", failure);
            for (PendingWrite entry : failed) {
                entry.result.completeExceptionally(error);
            }
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException("WorldStore batch committer failed", failure);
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

    private static List<PendingWrite> drain(ArrayDeque<PendingWrite> pending, int maxEntries) {
        List<PendingWrite> batch = new ArrayList<>(Math.min(maxEntries, pending.size()));
        WorldStoreClient batchClient = null;
        Set<ChunkKey> seen = new HashSet<>();
        int payloadBytes = 0;
        while (!pending.isEmpty() && batch.size() < maxEntries) {
            PendingWrite candidate = pending.peekFirst();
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
            pending.removeFirst();
            batch.add(candidate);
            payloadBytes += candidate.payload.length;
            if (payloadBytes >= MAX_BATCH_PAYLOAD_BYTES) {
                break;
            }
        }
        return batch;
    }

    private static void executeBatch(BatchKey key, List<PendingWrite> batch) {
        PendingWrite first = batch.get(0);
        List<WorldStoreClient.BatchWrite> writes = new ArrayList<>(batch.size());
        int payloadBytes = 0;
        for (PendingWrite entry : batch) {
            writes.add(new WorldStoreClient.BatchWrite(entry.chunkX, entry.chunkZ, entry.type, entry.operationId,
                    entry.previousSequence, entry.payload));
            payloadBytes += entry.payload.length;
        }
        WorldStoreClient client = first.client;
        int transportAttempts = 0;
        try {
            List<Long> sequences;
            while (true) {
                try {
                    sequences = client.commitBatch(key.regionId, key.epoch, writes);
                    break;
                } catch (StatusRuntimeException exception) {
                    Status.Code code = exception.getStatus().getCode();
                    if (code == Status.Code.FAILED_PRECONDITION) {
                        completeAll(batch, new LoomEpochTable.StaleWriteException(
                                "shared authority rejected stale online WorldStore batch epoch " + key.epoch
                                        + " region " + key.regionId + ": " + exception.getStatus()));
                        return;
                    }
                    if (code == Status.Code.ABORTED) {
                        completeAll(batch, new RetryIndividuallyException(
                                "WorldStore batch conflicted for region " + key.regionId + ": "
                                        + exception.getStatus()));
                        return;
                    }
                    if (code == Status.Code.UNAVAILABLE && ++transportAttempts < MAX_TRANSPORT_ATTEMPTS) {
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
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED world={} region={},{} epoch={} entries={} bytes={}",
                    key.regionId.world(), key.regionId.x(), key.regionId.z(), key.epoch, batch.size(), payloadBytes);
        } catch (Throwable failure) {
            completeAll(batch, failure instanceof IOException io ? io
                    : new IOException("WorldStore batch commit failed", failure));
            if (failure instanceof Error fatal) {
                throw fatal;
            }
        }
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
            this.payload = payload.clone();
        }
    }

    private static final class BatchLane {
        private final ArrayDeque<PendingWrite> pending = new ArrayDeque<>();
        private boolean leaderActive;
        private boolean retired;
    }
}
