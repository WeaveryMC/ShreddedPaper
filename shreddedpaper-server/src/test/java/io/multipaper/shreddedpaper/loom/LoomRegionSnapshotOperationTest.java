package io.multipaper.shreddedpaper.loom;

import mc.weavery.loom.region.RegionId;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.world.level.ChunkPos;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomRegionSnapshotOperationTest {
    private static final UUID OPERATION_ID = UUID.fromString("42a578ba-c074-4b4c-987c-31c463af8c14");

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void ambiguousRetryUsesTheExactFirstCapturePayloadAndReceipt() throws Exception {
        List<byte[]> attempts = new ArrayList<>();
        List<Long> epochs = new ArrayList<>();
        List<Long> previousSequences = new ArrayList<>();
        List<String> formats = new ArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        LoomRegionSnapshotOperation operation = operation(3L,
                (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) -> {
                    assertEquals(new RegionId("minecraft:overworld", 0, 0), region);
                    assertEquals(OPERATION_ID, operationId);
                    assertEquals(64, chunkCount);
                    attempts.add(exactPayload);
                    epochs.add(epoch);
                    previousSequences.add(previousSequence);
                    formats.add(payloadFormat);
                    if (calls.incrementAndGet() == 1) {
                        throw new IllegalStateException("ambiguous transport failure");
                    }
                    return 9L;
                });
        operation.initializeCapture(7L, validCapture(7L));

        assertThrows(IllegalStateException.class, operation::commit);
        byte[] firstPayload = operation.exactPayload();
        assertNotNull(firstPayload);
        assertEquals(64, LoomRegionCheckpoint.read(firstPayload).chunks());
        assertEquals(9L, operation.commit());
        assertEquals(9L, operation.commit());
        assertEquals(2, calls.get());
        assertEquals(9L, operation.replay());
        assertEquals(3, calls.get());
        assertArrayEquals(firstPayload, attempts.get(0));
        assertArrayEquals(firstPayload, attempts.get(1));
        assertArrayEquals(firstPayload, attempts.get(2));
        assertArrayEquals(firstPayload, operation.exactPayload());
        assertEquals(List.of(7L, 7L, 7L), epochs);
        assertEquals(List.of(3L, 3L, 3L), previousSequences);
        assertEquals(List.of(LoomRegionSnapshotOperation.PAYLOAD_FORMAT, LoomRegionSnapshotOperation.PAYLOAD_FORMAT,
                LoomRegionSnapshotOperation.PAYLOAD_FORMAT), formats);
    }

    @Test
    void replayRejectsADifferentReceiptSequence() {
        AtomicInteger calls = new AtomicInteger();
        LoomRegionSnapshotOperation operation = operation(3L,
                (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) ->
                        calls.incrementAndGet() == 1 ? 4L : 5L);
        operation.initializeCapture(7L, validCapture(7L));
        assertEquals(4L, operation.commit());
        assertThrows(IllegalStateException.class, operation::replay);
        assertEquals(2, calls.get());
    }

    @Test
    void retryCannotChangeRequestOrCapturedEpoch() {
        AtomicInteger calls = new AtomicInteger();
        LoomRegionSnapshotOperation operation = operation(3L,
                (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) -> {
                    calls.incrementAndGet();
                    return 4L;
                });
        operation.initializeCapture(7L, validCapture(7L));

        assertThrows(IllegalArgumentException.class, () -> operation.requireSameRequest(4L));
        assertThrows(IllegalStateException.class, () -> operation.requireEpoch(8L));
        assertThrows(IllegalArgumentException.class,
                () -> operation.initializeCapture(7L, validCapture(8L)));
        assertEquals(0, calls.get());
    }

    @Test
    void fixturePreparationIsSingleAttemptAndOnlyForTheFirstSnapshot() {
        LoomRegionSnapshotOperation first = operation(0L,
                (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) -> 1L);
        assertTrue(first.shouldPrepareFixture());
        assertFalse(first.shouldPrepareFixture());
        first.initializeCapture(7L, validCapture(7L));
        assertFalse(first.shouldPrepareFixture());

        LoomRegionSnapshotOperation later = operation(1L,
                (region, epoch, operationId, previousSequence, chunkCount, payloadFormat, exactPayload) -> 2L);
        assertFalse(later.shouldPrepareFixture());
    }

    private static LoomRegionSnapshotOperation operation(long previousSequence,
                                                         LoomRegionSnapshotOperation.Committer committer) {
        return new LoomRegionSnapshotOperation(new LoomRegionSnapshotOperation.Key(
                "minecraft:overworld", 0, 0, OPERATION_ID), previousSequence, committer);
    }

    private static LoomRegionCheckpoint.Capture validCapture(long epoch) {
        CompoundTag root = new CompoundTag();
        root.putInt("Format", 1);
        root.putString("World", "minecraft:overworld");
        root.putInt("RegionX", 0);
        root.putInt("RegionZ", 0);
        root.putInt("RegionShift", 3);
        root.putLong("Epoch", epoch);
        root.putInt("ChunkCount", 64);
        CompoundTag chunks = new CompoundTag();
        for (int x = 0; x < 8; x++) {
            for (int z = 0; z < 8; z++) {
                CompoundTag chunk = new CompoundTag();
                chunk.putInt("xPos", x);
                chunk.putInt("zPos", z);
                CompoundTag entry = new CompoundTag();
                entry.put("Chunk", chunk);
                chunks.put(Long.toString(ChunkPos.pack(x, z)), entry);
            }
        }
        root.put("Chunks", chunks);
        return new LoomRegionCheckpoint.Capture(root, 64);
    }
}
