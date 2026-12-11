package io.multipaper.shreddedpaper.loom;

import mc.weavery.loom.region.RegionId;
import net.minecraft.nbt.CompoundTag;

import java.util.UUID;

/** One stable operation ID and its exact first captured payload, retained only in this JVM. */
final class LoomWorldStoreOperation {
    private final Key key;
    private final int chunkX;
    private final int chunkZ;
    private final long previousSequence;
    private final LoomWorldStoreProbe.Fixture fixture;
    private final Committer committer;

    private long epoch;
    private CompoundTag snapshot;
    private byte[] exactPayload;
    private long sequence;
    private boolean locallyCommitted;
    private Throwable commitFailure;

    LoomWorldStoreOperation(Key key, int chunkX, int chunkZ, long previousSequence,
                            LoomWorldStoreProbe.Fixture fixture, Committer committer) {
        if (key == null || previousSequence < 0L || fixture == null || committer == null) {
            throw new IllegalArgumentException("invalid WorldStore save operation");
        }
        this.key = key;
        this.chunkX = chunkX;
        this.chunkZ = chunkZ;
        this.previousSequence = previousSequence;
        this.fixture = fixture;
        this.committer = committer;
    }

    synchronized Key key() {
        return key;
    }

    synchronized long previousSequence() {
        return previousSequence;
    }

    synchronized LoomWorldStoreProbe.Fixture fixture() {
        return fixture;
    }

    synchronized int chunkX() {
        return chunkX;
    }

    synchronized int chunkZ() {
        return chunkZ;
    }

    synchronized long epoch() {
        return epoch;
    }

    synchronized void requireSameRequest(int chunkX, int chunkZ, long previousSequence,
                                         LoomWorldStoreProbe.Fixture fixture) {
        if (this.chunkX != chunkX || this.chunkZ != chunkZ || this.previousSequence != previousSequence
                || this.fixture != fixture) {
            throw new IllegalArgumentException("WorldStore operation UUID was already used with different save parameters");
        }
    }

    synchronized void initializeSnapshot(long epoch, CompoundTag chunk) {
        if (epoch <= 0L || chunk == null) {
            throw new IllegalArgumentException("a positive epoch and chunk snapshot are required");
        }
        if (this.snapshot != null) {
            if (this.epoch != epoch) {
                throw new IllegalStateException("WorldStore operation retry cannot change its epoch");
            }
            return;
        }
        this.epoch = epoch;
        CompoundTag marked = chunk.copy();
        marked.putString(LoomWorldStoreProbe.MARKER_TAG, key.operationId().toString());
        marked.putString(LoomCheckpointProbe.PROBE_MARKER_TAG, key.operationId().toString());
        this.snapshot = marked;
    }

    synchronized CompoundTag snapshot() {
        if (snapshot == null) {
            throw new IllegalStateException("WorldStore operation has no captured snapshot");
        }
        return snapshot.copy();
    }

    synchronized boolean hasSnapshot() {
        return snapshot != null;
    }

    synchronized boolean locallyCommitted() {
        return locallyCommitted;
    }

    synchronized void markLocallyCommitted() {
        if (sequence <= 0L) {
            throw new IllegalStateException("cannot confirm a local write before its durable receipt");
        }
        locallyCommitted = true;
    }

    synchronized Throwable commitFailure() {
        return commitFailure;
    }

    synchronized long sequence() {
        return sequence;
    }

    synchronized byte[] exactPayload() {
        return exactPayload == null ? null : exactPayload.clone();
    }

    /**
     * Called at the real Moonrise commit boundary. The first call captures the actual serialized
     * NBT once. Every retry uses those exact bytes, even if Moonrise compressed the retry afresh.
     */
    synchronized long commit(long actualEpoch, CompoundTag actualChunk) {
        if (snapshot == null || actualEpoch != epoch || !snapshot.equals(actualChunk)) {
            throw new IllegalStateException("Moonrise write does not match the armed WorldStore operation");
        }
        if (sequence > 0L) {
            return sequence;
        }
        try {
            if (exactPayload == null) {
                exactPayload = LoomWorldStoreCodec.encode(actualChunk);
            }
            long committed = committer.commit(new RegionId(key.world(), key.regionX(), key.regionZ()),
                    chunkX, chunkZ, epoch, key.operationId(), previousSequence, exactPayload.clone());
            if (committed <= previousSequence) {
                throw new IllegalStateException("WorldStore returned a non-advancing sequence " + committed);
            }
            sequence = committed;
            commitFailure = null;
            return committed;
        } catch (Throwable throwable) {
            commitFailure = throwable;
            if (throwable instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (throwable instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("WorldStore durable commit failed", throwable);
        }
    }

    @FunctionalInterface
    interface Committer {
        long commit(RegionId region, int chunkX, int chunkZ, long epoch, UUID operationId,
                    long previousSequence, byte[] exactPayload) throws Exception;
    }

    record Key(String world, int regionX, int regionZ, UUID operationId) {
        Key {
            if (world == null || world.isBlank() || operationId == null
                    || operationId.getMostSignificantBits() == 0L && operationId.getLeastSignificantBits() == 0L) {
                throw new IllegalArgumentException("invalid WorldStore operation key");
            }
        }
    }
}
