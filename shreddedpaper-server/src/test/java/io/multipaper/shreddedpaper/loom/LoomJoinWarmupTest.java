package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.RegionId;
import net.minecraft.core.BlockPos;
import net.minecraft.world.level.ChunkPos;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Timeout(10)
final class LoomJoinWarmupTest {
    @Test
    void validatesRadiusRangeAndDisabledConfig() {
        ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.joinWarmupEnabled = true;
        config.joinWarmupRadius = 0;
        LoomJoinWarmup.validate(config);
        config.joinWarmupRadius = LoomJoinWarmup.MAX_RADIUS;
        LoomJoinWarmup.validate(config);
        config.joinWarmupRadius = -1;
        assertThrows(IllegalArgumentException.class, () -> LoomJoinWarmup.validate(config));
        config.joinWarmupRadius = LoomJoinWarmup.MAX_RADIUS + 1;
        assertThrows(IllegalArgumentException.class, () -> LoomJoinWarmup.validate(config));
        config.joinWarmupEnabled = false;
        LoomJoinWarmup.validate(config);
    }

    @Test
    void warmsTheAdmittedRegionCenterChunkSquare() {
        ChunkPos spawn = LoomJoinWarmup.chunkForPosition(new BlockPos(12804, 101, 12804));
        assertEquals(800, spawn.x);
        assertEquals(800, spawn.z);
        assertEquals(1, LoomJoinWarmup.chunkCount(0));
        assertEquals(9, LoomJoinWarmup.chunkCount(1));
        assertEquals(25, LoomJoinWarmup.chunkCount(2));
        assertEquals(49, LoomJoinWarmup.chunkCount(3));
    }

    @Test
    void selectsOnlyConfiguredWarmupWorlds() {
        RegionId overworld = new RegionId("minecraft:overworld", 100, 100);
        RegionId nether = new RegionId("minecraft:the_nether", 100, 100);
        ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        assertEquals(java.util.Set.of("minecraft:overworld"), config.joinWarmupWorlds);
        assertEquals(2, config.joinWarmupRadius);
        assertEquals(java.util.List.of(overworld), LoomJoinWarmup.warmupTargets(java.util.List.of(overworld, nether), config.joinWarmupWorlds));
        assertEquals(java.util.List.of(), LoomJoinWarmup.warmupTargets(java.util.List.of(nether), config.joinWarmupWorlds));
    }
}
