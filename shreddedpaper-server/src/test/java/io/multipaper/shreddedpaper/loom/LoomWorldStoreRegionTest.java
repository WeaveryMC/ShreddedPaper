package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LoomWorldStoreRegionTest {
    private static final UUID OPERATION_ID = UUID.fromString("42a578ba-c074-4b4c-987c-31c463af8c14");
    private static final String CHECKSUM = "ab".repeat(32);

    @Test
    void firstVersionMaterializesAndSameVersionOnlyValidates() {
        LoomWorldStoreRegion.Version stored = version(9L, 7L, OPERATION_ID, CHECKSUM);
        assertEquals(LoomWorldStoreRegion.RestoreMode.MATERIALIZE,
                LoomWorldStoreRegion.restoreMode(null, stored));
        assertEquals(LoomWorldStoreRegion.RestoreMode.VALIDATE,
                LoomWorldStoreRegion.restoreMode(stored, stored));
    }

    @Test
    void autoSaveAdmissionUsesZeroOnlyForAnEmptyStore() {
        assertEquals(0L, LoomWorldStoreRegion.admittedPreviousSequence(null, null));
        assertEquals(0L, LoomWorldStoreRegion.admittedPreviousSequence(
                version(9L, 7L, OPERATION_ID, CHECKSUM), null));
    }

    @Test
    void autoSaveAdmissionRequiresTheLatestVersionToBeMaterializedHere() {
        LoomWorldStoreRegion.Version latest = version(9L, 7L, OPERATION_ID, CHECKSUM);
        assertThrows(IllegalStateException.class,
                () -> LoomWorldStoreRegion.admittedPreviousSequence(null, latest));
        assertThrows(IllegalStateException.class,
                () -> LoomWorldStoreRegion.admittedPreviousSequence(version(8L, 7L,
                        UUID.randomUUID(), CHECKSUM), latest));
        assertEquals(9L, LoomWorldStoreRegion.admittedPreviousSequence(latest, latest));
    }

    @Test
    void everyDifferentVersionIsRejectedBeforeAnyRewrite() {
        LoomWorldStoreRegion.Version applied = version(9L, 7L, OPERATION_ID, CHECKSUM);
        assertThrows(IllegalStateException.class, () -> LoomWorldStoreRegion.restoreMode(applied,
                version(10L, 7L, OPERATION_ID, CHECKSUM)));
        assertThrows(IllegalStateException.class, () -> LoomWorldStoreRegion.restoreMode(applied,
                version(9L, 8L, OPERATION_ID, CHECKSUM)));
        assertThrows(IllegalStateException.class, () -> LoomWorldStoreRegion.restoreMode(applied,
                version(9L, 7L, UUID.randomUUID(), CHECKSUM)));
        assertThrows(IllegalStateException.class, () -> LoomWorldStoreRegion.restoreMode(applied,
                version(9L, 7L, OPERATION_ID, "cd".repeat(32))));
    }

    private static LoomWorldStoreRegion.Version version(long sequence, long epoch, UUID operationId, String checksum) {
        return new LoomWorldStoreRegion.Version(sequence, epoch, operationId, "node-a", 64, checksum);
    }
}
