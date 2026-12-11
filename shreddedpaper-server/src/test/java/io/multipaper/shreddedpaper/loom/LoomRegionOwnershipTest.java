package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomRegionOwnershipTest {
    @Test
    void emptyAllowlistAllowsEveryRegion() {
        LoomRegionRuntime.RegionOwnership ownership = LoomRegionRuntime.RegionOwnership.parse(Set.of());
        assertFalse(ownership.restricted());
        assertTrue(ownership.allows(0, 0));
        assertTrue(ownership.allows(100, 100));
        assertTrue(ownership.allows(-7, 12));
    }

    @Test
    void nullAllowlistBehavesLikeEmpty() {
        LoomRegionRuntime.RegionOwnership ownership = LoomRegionRuntime.RegionOwnership.parse(null);
        assertFalse(ownership.restricted());
        assertTrue(ownership.allows(42, -42));
    }

    @Test
    void nonEmptyAllowlistAllowsOnlyListedCenters() {
        LoomRegionRuntime.RegionOwnership ownership =
                LoomRegionRuntime.RegionOwnership.parse(Set.of("100,100", " -3 , 7 "));
        assertTrue(ownership.restricted());
        assertTrue(ownership.allows(100, 100));
        assertTrue(ownership.allows(-3, 7));
        assertFalse(ownership.allows(104, 100));
        assertFalse(ownership.allows(100, 104));
        assertFalse(ownership.allows(0, 0));
    }

    @Test
    void regionCoordinatesAreMatchedExactlyNotAsChunks() {
        LoomRegionRuntime.RegionOwnership ownership = LoomRegionRuntime.RegionOwnership.parse(Set.of("1,1"));
        assertTrue(ownership.allows(1, 1));
        // A Region center of 8 is not the same as 8 chunk coordinates inside Region 1.
        assertFalse(ownership.allows(8, 8));
    }

    @Test
    void malformedEntriesFailFast() {
        assertThrows(IllegalArgumentException.class,
                () -> LoomRegionRuntime.RegionOwnership.parse(Set.of("100")));
        assertThrows(IllegalArgumentException.class,
                () -> LoomRegionRuntime.RegionOwnership.parse(Set.of("100;100")));
        assertThrows(IllegalArgumentException.class,
                () -> LoomRegionRuntime.RegionOwnership.parse(Set.of("100,100,100")));
        assertThrows(IllegalArgumentException.class,
                () -> LoomRegionRuntime.RegionOwnership.parse(Set.of("99999999999,0")));
        assertThrows(IllegalArgumentException.class,
                () -> LoomRegionRuntime.RegionOwnership.parse(Set.of(" , ")));
    }
}
