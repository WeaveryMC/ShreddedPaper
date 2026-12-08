package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.concurrentutil.util.Priority;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.status.ChunkStatus;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Console-only experiment. Captures and restores only an isolated, probe-owned Region. */
public final class LoomCheckpointProbe {
    private LoomCheckpointProbe() {
    }

    public static CompletableFuture<String> capture(ServerLevel level, RegionPos region) {
        return execute(level, region, false);
    }

    public static CompletableFuture<String> restore(ServerLevel level, RegionPos region) {
        return execute(level, region, true);
    }

    private static CompletableFuture<String> execute(ServerLevel level, RegionPos region, boolean restore) {
        if (!ShreddedPaperConfiguration.get().loom.enabled || !ShreddedPaperConfiguration.get().loom.checkpointProbeEnabled) {
            return CompletableFuture.failedFuture(new IllegalStateException("Loom checkpoint probe is disabled"));
        }
        if (!level.players().isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException("checkpoint probe requires no online players"));
        }
        long ticket = ChunkTaskScheduler.getNextChunkLoadId();
        Path directory = Path.of(ShreddedPaperConfiguration.get().loom.checkpointDirectory)
                .resolve(WorldUtil.getWorldName(level)).resolve(region.x + "_" + region.z);
        CompletableFuture<String> operation = loadAndHold(level, region, ticket)
                .thenCompose(ignored -> scheduleCall(level, region, () -> {
                    ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
                    for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                        for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                            manager.loadPoiChunk(x, z);
                        }
                    }
                    LoomCheckpointFixture fixture = restore ? LoomCheckpointFixture.prepare(level, region) : null;
                    long epoch = LoomWriteFence.capture(level, region.getLowerChunkX(), region.getLowerChunkZ());
                    if (epoch == 0) {
                        epoch = LoomWriteFence.activate(level, region, 1);
                    }
                    return new Session(LoomRegionCheckpoint.capture(level, region, epoch), fixture);
                }))
                .thenApplyAsync(session -> {
                    try {
                        LoomRegionCheckpoint.write(session.capture(), directory);
                        return new Session(LoomRegionCheckpoint.read(directory.resolve("checkpoint.nbt")), session.fixture());
                    } catch (java.io.IOException exception) {
                        throw new CompletionException(exception);
                    }
                })
                .thenCompose(session -> {
                    if (!restore) {
                        return CompletableFuture.completedFuture("LOOM_CHECKPOINT_CAPTURED world=" + session.capture().world()
                                + " region=" + region + " chunks=" + session.capture().chunks() + " epoch=" + session.capture().epoch());
                    }
                    long discardedBefore = LoomWriteFence.discardedWrites();
                    return level.chunkScheduler.schedule(region, () -> LoomRegionRestore.drain(level))
                            .thenCompose(ignored -> injectStaleWrite(level, session.capture()))
                            .thenCompose(gate -> scheduleCall(level, region, () -> {
                        session.fixture().mutate(level);
                        LoomRegionRestore.Result result = LoomRegionRestore.restore(level, region, session.capture(), ticket);
                        if (LoomWriteFence.discardedWrites() <= discardedBefore) {
                            throw new IllegalStateException("old epoch write was not rejected at the commit boundary");
                        }
                        LoomRegionCheckpoint.verifyRestored(level, region, session.capture());
                        session.fixture().verify(level);
                        return "LOOM_CHECKPOINT_RESTORED world=" + session.capture().world() + " region=" + region
                                + " chunks=" + result.loadedChunks() + " epoch=" + result.epoch() + " fixture=verified"
                                + " staleWritesDiscarded=" + (LoomWriteFence.discardedWrites() - discardedBefore);
                    }));
                });
        return operation.handle((result, error) -> release(level, region, ticket)
                .handle((ignored, cleanupError) -> {
                    if (error != null) {
                        if (cleanupError != null) {
                            error.addSuppressed(cleanupError);
                        }
                        throw new CompletionException(error);
                    }
                    if (cleanupError != null) {
                        throw new CompletionException(cleanupError);
                    }
                    return result;
                })).thenCompose(future -> future);
    }

    private static <T> CompletableFuture<T> scheduleCall(ServerLevel level, RegionPos region, Supplier<T> action) {
        CompletableFuture<T> result = new CompletableFuture<>();
        level.chunkScheduler.schedule(region, () -> {
            try {
                result.complete(action.get());
            } catch (Throwable throwable) {
                result.completeExceptionally(throwable);
            }
        });
        return result;
    }

    private static CompletableFuture<Void> loadAndHold(ServerLevel level, RegionPos region, long ticket) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        int expected = RegionPos.REGION_SIZE * RegionPos.REGION_SIZE;
        int ticketLevel = ChunkTaskScheduler.getTicketLevel(ChunkStatus.FULL);
        ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
        ((ChunkSystemServerLevel) level).moonrise$loadChunksAsync(
                region.getLowerChunkX(), region.getUpperChunkX(), region.getLowerChunkZ(), region.getUpperChunkZ(),
                ChunkStatus.FULL, Priority.NORMAL, chunks -> {
                    try {
                        if (chunks.size() != expected) {
                            throw new IllegalStateException("expected " + expected + " loaded chunks, got " + chunks.size());
                        }
                        for (ChunkAccess chunk : chunks) {
                            if (chunk == null) {
                                throw new IllegalStateException("chunk loader returned null");
                            }
                            manager.addTicketAtLevel(ChunkTaskScheduler.CHUNK_LOAD, chunk.getPos(), ticketLevel, ticket);
                        }
                        result.complete(null);
                    } catch (Throwable throwable) {
                        result.completeExceptionally(throwable);
                    }
                });
        return result.orTimeout(30, TimeUnit.SECONDS);
    }

    private static CompletableFuture<LoomWriteFence.CommitGate> injectStaleWrite(ServerLevel level,
                                                                                   LoomRegionCheckpoint.Capture capture) {
        return CompletableFuture.supplyAsync(() -> {
            LoomWriteFence.CommitGate gate;
            try {
                CompoundTag chunks = capture.data().getCompound("Chunks").orElseThrow();
                String key = chunks.keySet().iterator().next();
                int x = ChunkPos.getX(Long.parseLong(key));
                int z = ChunkPos.getZ(Long.parseLong(key));
                gate = LoomWriteFence.armProbeGate(x, z);
                CompoundTag stale = chunks.getCompound(key).orElseThrow().getCompound("Chunk").orElseThrow().copy();
                stale.putLong("InhabitedTime", Long.MAX_VALUE);
                ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO.scheduleSave(level, x, z, stale,
                        ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO.RegionFileType.CHUNK_DATA,
                        Priority.NORMAL);
                if (!gate.entered().await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("stale write did not reach the Moonrise commit boundary");
                }
                return gate;
            } catch (Throwable throwable) {
                LoomWriteFence.releaseProbeGate();
                throw new CompletionException(throwable);
            }
        });
    }

    private record Session(LoomRegionCheckpoint.Capture capture, LoomCheckpointFixture fixture) {
    }

    private static CompletableFuture<Void> release(ServerLevel level, RegionPos region, long ticket) {
        return level.chunkScheduler.schedule(region, () -> {
            LoomWriteFence.releaseProbeGate();
            int ticketLevel = ChunkTaskScheduler.getTicketLevel(ChunkStatus.FULL);
            ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
            for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                    manager.removeTicketAtLevel(ChunkTaskScheduler.CHUNK_LOAD, new ChunkPos(x, z), ticketLevel, ticket);
                }
            }
            manager.processTicketUpdates();
        });
    }
}
