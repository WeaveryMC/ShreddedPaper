package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** JVM-local write epochs. This is not a distributed storage authorization protocol. */
public final class LoomWriteFence {
    private static final LoomEpochTable EPOCHS = new LoomEpochTable();
    private static final AtomicLong DISCARDED_WRITES = new AtomicLong();
    private static volatile CommitGate probeGate;
    private static volatile CommitAuthorizer commitAuthorizer;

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
        awaitProbeGate(chunkX, chunkZ);
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        EPOCHS.require(WorldUtil.getWorldName(world), region.x, region.z, epoch);
        CommitAuthorizer authorizer = commitAuthorizer;
        if (authorizer != null) {
            authorizer.authorize(WorldUtil.getWorldName(world), chunkX, chunkZ, epoch);
        }
    }

    /** Enabled only by the explicit two-JVM migration probe. */
    public static void configureCommitAuthorizer(CommitAuthorizer authorizer) {
        commitAuthorizer = authorizer;
    }

    @FunctionalInterface
    public interface CommitAuthorizer {
        void authorize(String world, int chunkX, int chunkZ, long epoch);
    }

    public static void discarded() {
        DISCARDED_WRITES.incrementAndGet();
    }

    public static long discardedWrites() {
        return DISCARDED_WRITES.get();
    }

    /** Test-only gate used by the explicitly enabled checkpoint probe. */
    public static CommitGate armProbeGate(int chunkX, int chunkZ) {
        CommitGate gate = new CommitGate(chunkX, chunkZ, new CountDownLatch(1), new CountDownLatch(1));
        if (probeGate != null) {
            throw new IllegalStateException("a checkpoint commit gate is already armed");
        }
        probeGate = gate;
        return gate;
    }

    public static void releaseProbeGate() {
        CommitGate gate = probeGate;
        if (gate != null) {
            gate.release().countDown();
        }
    }

    private static void awaitProbeGate(int chunkX, int chunkZ) {
        CommitGate gate = probeGate;
        if (gate == null || gate.chunkX() != chunkX || gate.chunkZ() != chunkZ) {
            return;
        }
        gate.entered().countDown();
        try {
            if (!gate.release().await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timed out waiting for the checkpoint commit gate");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted at the checkpoint commit gate", exception);
        } finally {
            probeGate = null;
        }
    }

    public static void clear() {
        EPOCHS.clear();
        releaseProbeGate();
        probeGate = null;
        commitAuthorizer = null;
    }

    public record CommitGate(int chunkX, int chunkZ, CountDownLatch entered, CountDownLatch release) {
    }
}
