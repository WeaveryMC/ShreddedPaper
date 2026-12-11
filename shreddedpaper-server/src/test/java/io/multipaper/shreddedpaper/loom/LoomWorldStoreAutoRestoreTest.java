package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreAutoRestoreTest {
    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void startupRecoveryIsOptIn() {
        var config = new ShreddedPaperConfiguration().new Loom();
        assertTrue(LoomWorldStoreAutoRestore.configuredRegions(config).isEmpty());
    }

    @Test
    void startupRecoveryRejectsAProbeConflictAndAnInvalidDeadline() {
        var config = new ShreddedPaperConfiguration().new Loom();
        config.worldStoreAutoRestoreRegions = Set.of("100,100");
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));

        config.worldStoreProbeEnabled = true;
        config.migrationProbeEnabled = true;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));

        config.migrationProbeEnabled = false;
        config.worldStoreAutoRestoreTimeoutMillis = 0;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));
    }

    @Test
    void startupRecoveryMustCoverEveryEnabledAutoSaveCenter() {
        var config = new ShreddedPaperConfiguration().new Loom();
        config.worldStoreProbeEnabled = true;
        config.worldStoreAutoRestoreRegions = Set.of("-2, 7", "100,100");
        config.worldStoreAutoSaveRegions = Set.of("100,100", "111,111");
        assertEquals(Set.of(new RegionPos(-2, 7), new RegionPos(100, 100)),
                LoomWorldStoreAutoRestore.configuredRegions(config));

        config.worldStoreAutoSaveIntervalMillis = 1000;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));

        config.worldStoreAutoSaveRegions = Set.of("100,100");
        assertEquals(Set.of(new RegionPos(-2, 7), new RegionPos(100, 100)),
                LoomWorldStoreAutoRestore.configuredRegions(config));
    }

    @Test
    void startupRecoveryRejectsCoordinatesThatWouldWrapOrCrossTheWorldBounds() {
        var config = new ShreddedPaperConfiguration().new Loom();
        config.worldStoreProbeEnabled = true;
        config.worldStoreAutoRestoreRegions = Set.of("234375,0");
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));
        config.worldStoreAutoRestoreRegions = Set.of("2147483647,0");
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreAutoRestore.configuredRegions(config));
    }
}
