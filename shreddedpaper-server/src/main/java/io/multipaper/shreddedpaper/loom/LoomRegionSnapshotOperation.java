package io.multipaper.shreddedpaper.loom;

import mc.weavery.loom.region.RegionId;

import java.io.IOException;
import java.util.UUID;

/**
 * One full-Region snapshot operation. The first capture, its epoch and its exact compressed bytes
 * are retained in this JVM so an ambiguous commit can be retried without capturing or encoding a
 * different world version.
 */
final class LoomRegionSnapshotOperation {
    static final String PAYLOAD_FORMAT = "moonrise-region-checkpoint-v1";
    static final int REGION_CHUNKS = 64;

    private final Key key;
    private final long previousSequence;
    private final Committer committer;

    private long epoch;
    private LoomRegionCheckpoint.Capture capture;
    private byte[] exactPayload;
    private long sequence;
    private boolean fixturePreparationAttempted;

    LoomRegionSnapshotOperation(Key key, long previousSequence, Committer committer) {
        if (key == null || previousSequence < 0L || committer == null) {
            throw new IllegalArgumentException("invalid Region snapshot operation");
        }
        this.key = key;
        this.previousSequence = previousSequence;
        this.committer = committer;
    }

    synchronized Key key() {
        return this.key;
    }

    synchronized long previousSequence() {
        return this.previousSequence;
    }

    synchronized long epoch() {
        return this.epoch;
    }

    synchronized long sequence() {
        return this.sequence;
    }

    synchronized boolean hasCapture() {
        return this.capture != null;
    }

    /** Returns true once for the first snapshot, including retries after a failed capture. */
    synchronized boolean shouldPrepareFixture() {
        if (this.previousSequence != 0L || this.fixturePreparationAttempted) {
            return false;
        }
        this.fixturePreparationAttempted = true;
        return true;
    }

    synchronized void requireSameRequest(long previousSequence) {
        if (this.previousSequence != previousSequence) {
            throw new IllegalArgumentException(
                    "Region snapshot operation UUID was already used with a different previous sequence");
        }
    }

    synchronized void requireEpoch(long epoch) {
        if (epoch <= 0L) {
            throw new IllegalArgumentException("Region snapshot epoch must be positive");
        }
        if (this.capture != null && this.epoch != epoch) {
            throw new IllegalStateException("Region snapshot retry requires its original epoch " + this.epoch
                    + " instead of " + epoch);
        }
    }

    /** Called under the Region scheduler write lock, before any RPC or payload encoding. */
    synchronized void initializeCapture(long epoch, LoomRegionCheckpoint.Capture capture) {
        requireEpoch(epoch);
        if (capture == null || capture.chunks() != REGION_CHUNKS || capture.epoch() != epoch) {
            throw new IllegalArgumentException("a complete Region capture at the leased epoch is required");
        }
        if (this.capture != null) {
            return;
        }
        if (!capture.world().equals(this.key.world())) {
            throw new IllegalArgumentException("Region snapshot capture belongs to a different world");
        }
        this.epoch = epoch;
        this.capture = capture;
    }

    synchronized byte[] exactPayload() {
        return this.exactPayload == null ? null : this.exactPayload.clone();
    }

    /** Encodes once and retains the first successful receipt for ordinary local completion. */
    synchronized long commit() {
        return this.commitLocked(false);
    }

    /** Replays an already receipted operation over RPC and requires the original sequence. */
    synchronized long replay() {
        if (this.sequence <= 0L || this.exactPayload == null) {
            throw new IllegalStateException("Region snapshot replay requires a committed exact payload");
        }
        return this.commitLocked(true);
    }

    private long commitLocked(boolean replay) {
        if (this.capture == null) {
            throw new IllegalStateException("Region snapshot operation has no capture");
        }
        if (this.sequence > 0L && !replay) {
            return this.sequence;
        }
        if (this.exactPayload == null) {
            final byte[] encoded;
            final LoomRegionCheckpoint.Capture decoded;
            try {
                encoded = LoomRegionCheckpoint.encode(this.capture);
                decoded = LoomRegionCheckpoint.read(encoded);
            } catch (IOException exception) {
                throw new IllegalStateException("cannot encode the complete Region snapshot", exception);
            }
            if (decoded.chunks() != REGION_CHUNKS || decoded.epoch() != this.epoch
                    || !decoded.data().equals(this.capture.data())) {
                throw new IllegalStateException("encoded Region snapshot did not read back identically");
            }
            this.exactPayload = encoded;
        }
        try {
            long committed = this.committer.commit(this.key.region(), this.epoch, this.key.operationId(),
                    this.previousSequence, REGION_CHUNKS, PAYLOAD_FORMAT, this.exactPayload.clone());
            if (replay && committed != this.sequence) {
                throw new IllegalStateException("WorldStore replay returned sequence " + committed
                        + " instead of original sequence " + this.sequence);
            }
            if (!replay && committed <= this.previousSequence) {
                throw new IllegalStateException("WorldStore returned a non-advancing snapshot sequence " + committed);
            }
            if (!replay) {
                this.sequence = committed;
            }
            return committed;
        } catch (RuntimeException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new IllegalStateException("WorldStore Region snapshot commit failed", exception);
        }
    }

    @FunctionalInterface
    interface Committer {
        long commit(RegionId region, long epoch, UUID operationId, long previousSequence,
                    int chunkCount, String payloadFormat, byte[] exactPayload) throws Exception;
    }

    record Key(String world, int regionX, int regionZ, UUID operationId) {
        Key {
            if (world == null || world.isBlank() || operationId == null
                    || operationId.getMostSignificantBits() == 0L && operationId.getLeastSignificantBits() == 0L) {
                throw new IllegalArgumentException("invalid Region snapshot operation key");
            }
        }

        RegionId region() {
            return new RegionId(this.world, this.regionX, this.regionZ);
        }
    }
}
