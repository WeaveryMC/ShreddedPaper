package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.concurrentutil.util.Priority;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.chunk.LevelChunk;
import net.minecraft.world.level.chunk.status.ChunkStatus;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Materializes one committed chunk in an empty, disposable target world. */
public final class LoomWorldStoreRestore {
    private static final int PROBE_TIMEOUT_SECONDS = 30;
    private static final AtomicBoolean RESTORING = new AtomicBoolean();
    private static final Map<RegionId, Version> APPLIED = new ConcurrentHashMap<>();

    private LoomWorldStoreRestore() {
    }

    public static CompletableFuture<String> restore(ServerLevel level, RegionPos region, String fixture) {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        if (!config.worldStoreProbeEnabled || config.enabled || RegionPos.REGION_SIZE != 8 || !level.players().isEmpty()
                || !fixture.equals("stone") && !fixture.equals("gold")) {
            return CompletableFuture.failedFuture(new IllegalStateException("invalid isolated WorldStore restore"));
        }
        RegionId id = new RegionId(WorldUtil.getWorldName(level), region.x, region.z);
        if (!RESTORING.compareAndSet(false, true)) {
            return CompletableFuture.failedFuture(new IllegalStateException("another WorldStore restore is active"));
        }
        Duration timeout = Duration.ofMillis(config.rpcTimeoutMillis);
        final RegionControlClient control;
        try {
            control = new RegionControlClient(config.sidecarAddress, config.nodeId,
                    Duration.ofMillis(config.leaseDurationMillis), timeout);
        } catch (RuntimeException exception) {
            RESTORING.set(false);
            return CompletableFuture.failedFuture(exception);
        }
        int chunkX = region.getLowerChunkX();
        int chunkZ = region.getLowerChunkZ();
        CompletableFuture<String> complete = CompletableFuture.supplyAsync(() -> {
            Lease initial = control.acquire(id);
            Lease lease = control.renew(id, initial.epoch());
            if (lease.epoch() != initial.epoch() || !lease.owner().equals(config.nodeId)
                    || lease.state() != Lease.State.LEADER || !lease.expiresAt().isAfter(Instant.now())) {
                throw new IllegalStateException("WorldStore restore requires the current owner lease");
            }
            try (WorldStoreClient journal = new WorldStoreClient(config.sidecarAddress, config.nodeId, timeout)) {
                WorldStoreClient.StoredChunk stored = journal.readChunk(id, chunkX, chunkZ, lease.epoch());
                if (stored.writtenEpoch() >= lease.epoch()) {
                    throw new IllegalStateException("WorldStore restore requires a chunk saved by a prior epoch");
                }
                CompoundTag chunk = LoomWorldStoreCodec.decode(stored.payload(), chunkX, chunkZ);
                return new Snapshot(lease, new Version(stored.writtenEpoch(), stored.sequence(),
                        chunk.getStringOr(LoomWorldStoreProbe.MARKER_TAG, "")), chunk);
            } catch (IOException exception) {
                throw new CompletionException(exception);
            }
        }).thenCompose(snapshot -> LoomCheckpointProbe.scheduleCall(level, region, () -> {
            if (!level.players().isEmpty()) {
                throw new IllegalStateException("WorldStore restore requires a world without players");
            }
            Version previous = APPLIED.get(id);
            if (previous != null) {
                if (!previous.equals(snapshot.version())) {
                    throw new IllegalStateException("this pilot cannot overwrite a materialized chunk with another version");
                }
                return new Materialization(snapshot, null);
            }
            if (level.moonrise$getChunkTaskScheduler().chunkHolderManager.getChunkHolder(chunkX, chunkZ) != null
                    || LoomCheckpointProbe.readChunkFromDisk(level, chunkX, chunkZ) != null) {
                throw new IllegalStateException("initial WorldStore restore requires an empty, unloaded target chunk");
            }
            long epoch = snapshot.lease().epoch();
            LoomWriteFence.armRegion(id.world(), id.x(), id.z(), epoch,
                    (world, cx, cz, writeEpoch) -> control.authorizeWrite(id, writeEpoch));
            LoomWriteFence.CommitGate gate = LoomWriteFence.armProbeGate(level, chunkX, chunkZ, epoch);
            try {
                LoomWriteFence.withProbeWriteEpoch(epoch, () -> {
                    MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, snapshot.chunk(),
                            MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, Priority.HIGHEST);
                    return null;
                });
                return new Materialization(snapshot, gate);
            } catch (RuntimeException | Error failure) {
                LoomWriteFence.abandonProbeGate(gate);
                throw failure;
            }
        })).thenComposeAsync(materialized -> {
            if (materialized.gate() != null) {
                awaitCacheWrite(materialized.gate());
                LoomRegionRestore.drain(level);
            }
            return LoomCheckpointProbe.scheduleCall(level, region, () -> {
                Snapshot snapshot = materialized.snapshot();
                Version version = snapshot.version();
                CompoundTag disk = LoomCheckpointProbe.readChunkFromDisk(level, chunkX, chunkZ);
                if (disk == null || !disk.getStringOr(LoomWorldStoreProbe.MARKER_TAG, "").equals(version.marker())) {
                    throw new IllegalStateException("WorldStore marker did not reach the target Region file");
                }
                if (!(level.getChunkSource().getChunk(chunkX, chunkZ, ChunkStatus.FULL, true) instanceof LevelChunk chunk)
                        || !chunk.getBlockState(LoomWorldStoreProbe.fixturePosition(level, chunkX, chunkZ))
                                .is(fixture.equals("gold") ? Blocks.GOLD_BLOCK : Blocks.STONE)) {
                    throw new IllegalStateException("restored WorldStore chunk did not contain the expected " + fixture + " block");
                }
                APPLIED.put(id, version);
                return "LOOM_WORLDSTORE_RESTORED epoch=" + snapshot.lease().epoch() + " writtenEpoch=" + version.epoch()
                        + " sequence=" + version.sequence() + " fixture=" + fixture;
            });
        });
        return complete.whenCompleteAsync((ignored, failure) -> {
            try {
                control.close();
            } finally {
                RESTORING.set(false);
            }
        });
    }

    private static void awaitCacheWrite(LoomWriteFence.CommitGate gate) {
        boolean entered = false;
        try {
            entered = gate.awaitEntered(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (!entered) {
                throw new IllegalStateException("target chunk did not reach Moonrise's commit boundary");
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
        if (gate.awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS) != LoomWriteFence.CommitOutcome.COMMITTED) {
            throw new IllegalStateException("Moonrise did not commit the restored WorldStore chunk");
        }
    }

    private record Version(long epoch, long sequence, String marker) {
    }

    private record Snapshot(Lease lease, Version version, CompoundTag chunk) {
    }

    private record Materialization(Snapshot snapshot, LoomWriteFence.CommitGate gate) {
    }
}
