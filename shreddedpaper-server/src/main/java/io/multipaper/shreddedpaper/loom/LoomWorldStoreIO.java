package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.concurrentutil.util.Priority;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;

import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/** Queues the exact probe chunk and observes the real Moonrise commit result. */
final class LoomWorldStoreIO {
    private static final int PROBE_TIMEOUT_SECONDS = 30;

    private LoomWorldStoreIO() {
    }

    static LoomWriteFence.CommitGate queue(ServerLevel level, int chunkX, int chunkZ, long epoch, CompoundTag data) {
        LoomWriteFence.CommitGate gate = LoomWriteFence.armProbeGate(level, chunkX, chunkZ, epoch);
        try {
            LoomWriteFence.withProbeWriteEpoch(epoch, () -> {
                MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, data,
                        MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, Priority.HIGHEST);
                return null;
            });
            return gate;
        } catch (RuntimeException | Error failure) {
            LoomWriteFence.abandonProbeGate(gate);
            throw failure;
        }
    }

    /** The waiter runs outside the Region lock; the actual commit runs on Moonrise I/O. */
    static LoomWriteFence.CommitOutcome awaitOutcome(LoomWriteFence.CommitGate gate) {
        boolean entered = false;
        try {
            entered = gate.awaitEntered(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (!entered) {
                throw new IllegalStateException("WorldStore chunk did not reach the Moonrise commit boundary");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new CompletionException(exception);
        } finally {
            if (entered) {
                gate.release();
            } else {
                LoomWriteFence.abandonProbeGate(gate);
            }
        }
        return gate.awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
}
