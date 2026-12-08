package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;

/** JVM-local write epochs. This is not a distributed storage authorization protocol. */
public final class LoomWriteFence {
    private static final LoomEpochTable EPOCHS = new LoomEpochTable();

    private LoomWriteFence() {
    }

    public static long activate(ServerLevel world, RegionPos region, long epoch) {
        return EPOCHS.activate(WorldUtil.getWorldName(world), region.x, region.z, epoch);
    }

    public static long capture(ServerLevel world, int chunkX, int chunkZ) {
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        return EPOCHS.current(WorldUtil.getWorldName(world), region.x, region.z);
    }

    public static void require(ServerLevel world, int chunkX, int chunkZ, long epoch) {
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        EPOCHS.require(WorldUtil.getWorldName(world), region.x, region.z, epoch);
    }

    public static void clear() {
        EPOCHS.clear();
    }

}
