package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.region.RegionPos;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreAutoSaveTest {
    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void regionEntriesUseRegionCenterCoordinatesAndRejectDimensionQualifiedIds() {
        Set<RegionPos> parsed = LoomWorldStoreAutoSave.parseRegions(Set.of(" 100, 100 ", "-2,7"));
        assertEquals(2, parsed.size());
        assertTrue(parsed.contains(new RegionPos(100, 100)));
        assertTrue(parsed.contains(new RegionPos(-2, 7)));
        assertThrows(IllegalArgumentException.class,
                () -> LoomWorldStoreAutoSave.parseRegions(Set.of("minecraft:overworld,100,100")));
        assertThrows(IllegalArgumentException.class,
                () -> LoomWorldStoreAutoSave.parseRegions(Set.of("2147483648,0")));
    }
}
