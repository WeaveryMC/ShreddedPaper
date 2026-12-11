package io.multipaper.shreddedpaper.loom;

import net.minecraft.SharedConstants;
import net.minecraft.nbt.CompoundTag;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreOperationTest {
    private static final UUID OPERATION_ID = UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7");

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void ambiguousRetryUsesTheExactFirstPayloadAndReceipt() {
        List<byte[]> attempts = new ArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        LoomWorldStoreOperation operation = operation((region, chunkX, chunkZ, epoch, operationId,
                                                       previousSequence, exactPayload) -> {
            calls.incrementAndGet();
            attempts.add(exactPayload);
            if (calls.get() == 1) {
                throw new IllegalStateException("ambiguous transport failure");
            }
            return 9L;
        });
        operation.initializeSnapshot(7L, validChunk());
        CompoundTag actual = operation.snapshot();

        assertThrows(IllegalStateException.class, () -> operation.commit(7L, actual));
        byte[] firstPayload = operation.exactPayload();
        assertFalse(operation.locallyCommitted());
        assertThrows(IllegalStateException.class, operation::markLocallyCommitted);

        assertEquals(9L, operation.commit(7L, actual));
        assertEquals(9L, operation.commit(7L, actual));
        assertEquals(2, calls.get());
        assertArrayEquals(firstPayload, attempts.get(0));
        assertArrayEquals(firstPayload, attempts.get(1));
        assertArrayEquals(firstPayload, operation.exactPayload());
        operation.markLocallyCommitted();
        assertTrue(operation.locallyCommitted());
    }

    @Test
    void moonriseMarkersAndEpochAreMatchedExactly() {
        AtomicInteger calls = new AtomicInteger();
        LoomWorldStoreOperation operation = operation((region, chunkX, chunkZ, epoch, operationId,
                                                       previousSequence, exactPayload) -> {
            calls.incrementAndGet();
            return 1L;
        });
        operation.initializeSnapshot(7L, validChunk());
        CompoundTag actual = operation.snapshot();
        assertEquals(OPERATION_ID.toString(), actual.getStringOr(LoomWorldStoreProbe.MARKER_TAG, ""));
        assertEquals(OPERATION_ID.toString(), actual.getStringOr(LoomCheckpointProbe.PROBE_MARKER_TAG, ""));

        assertThrows(IllegalStateException.class, () -> operation.commit(8L, actual));
        CompoundTag changed = actual.copy();
        changed.putString("changed", "not-the-armed-write");
        assertThrows(IllegalStateException.class, () -> operation.commit(7L, changed));
        assertEquals(0, calls.get());
    }

    @Test
    void stableUuidCannotBeReusedForDifferentSaveParameters() {
        LoomWorldStoreOperation operation = operation((region, chunkX, chunkZ, epoch, operationId,
                                                       previousSequence, exactPayload) -> 1L);
        operation.requireSameRequest(0, 0, 3L, LoomWorldStoreProbe.Fixture.STONE);
        assertThrows(IllegalArgumentException.class,
                () -> operation.requireSameRequest(1, 0, 3L, LoomWorldStoreProbe.Fixture.STONE));
        assertThrows(IllegalArgumentException.class,
                () -> operation.requireSameRequest(0, 0, 4L, LoomWorldStoreProbe.Fixture.STONE));
        assertThrows(IllegalArgumentException.class,
                () -> operation.requireSameRequest(0, 0, 3L, LoomWorldStoreProbe.Fixture.GOLD));
    }

    private static LoomWorldStoreOperation operation(LoomWorldStoreOperation.Committer committer) {
        return new LoomWorldStoreOperation(new LoomWorldStoreOperation.Key(
                "minecraft:overworld", 0, 0, OPERATION_ID), 0, 0, 3L,
                LoomWorldStoreProbe.Fixture.STONE, committer);
    }

    private static CompoundTag validChunk() {
        CompoundTag chunk = new CompoundTag();
        chunk.putInt("xPos", 0);
        chunk.putInt("zPos", 0);
        chunk.putInt(SharedConstants.DATA_VERSION_TAG,
                SharedConstants.getCurrentVersion().dataVersion().version());
        return chunk;
    }
}
