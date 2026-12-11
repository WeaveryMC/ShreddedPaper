package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.concurrentutil.util.Priority;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.io.ChunkSystemRegionFileStorage;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkTaskScheduler;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.status.ChunkStatus;
import net.minecraft.world.level.chunk.storage.RegionFile;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Console-only experiment. Captures and restores only an isolated, probe-owned Region. */
public final class LoomCheckpointProbe {
    static final String PROBE_MARKER_TAG = "LoomProbeMarker";
    private static final long PROBE_TIMEOUT_SECONDS = 30L;
    private static final long MAX_READ_BYTES = 256L * 1024L * 1024L;
    /**
     * Completes Region-scheduled futures from a daemon thread. Completing them on the Region
     * scheduler thread would run dependent network calls and gate waits while the Region lock
     * is still held.
     */
    private static final Executor COMPLETION_EXECUTOR = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "LoomCheckpointProbe-completion");
        thread.setDaemon(true);
        return thread;
    });

    private LoomCheckpointProbe() {
    }

    public static CompletableFuture<String> capture(ServerLevel level, RegionPos region) {
        return execute(level, region, false);
    }

    public static CompletableFuture<String> restore(ServerLevel level, RegionPos region) {
        return execute(level, region, true);
    }

    private static CompletableFuture<String> execute(ServerLevel level, RegionPos region, boolean restore) {
        if (!ShreddedPaperConfiguration.get().loom.checkpointProbeEnabled) {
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
                        // The standalone checkpoint probe has no shared authority by design. Install
                        // an explicit local-only authorizer rather than abusing a missing-authorizer
                        // bypass; shared-authority writes never use this callback.
                        epoch = LoomWriteFence.armLocalProbeRegion(
                                WorldUtil.getWorldName(level), region.x, region.z, 1);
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
                    String marker = UUID.randomUUID().toString();
                    return scheduleCall(level, region, () -> {
                        LoomRegionRestore.drain(level);
                        return injectCaptureWrite(level, session.capture(), marker);
                    }).thenCompose(injected -> scheduleCall(level, region, () -> {
                        session.fixture().mutate(level);
                        LoomRegionRestore.Result result = LoomRegionRestore.restore(level, region, session.capture(), ticket,
                                () -> verifyStaleDiscard(level, injected));
                        LoomRegionCheckpoint.verifyRestored(level, region, session.capture());
                        session.fixture().verify(level);
                        return "LOOM_CHECKPOINT_RESTORED world=" + session.capture().world() + " region=" + region
                                + " chunks=" + result.loadedChunks() + " epoch=" + result.epoch() + " fixture=verified"
                                + " staleOutcome=STALE_DISCARDED staleMarkerAbsent=true";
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

    private static void verifyStaleDiscard(ServerLevel level, InjectedWrite injected) {
        LoomWriteFence.CommitOutcome outcome = injected.gate().awaitOutcome(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (outcome != LoomWriteFence.CommitOutcome.STALE_DISCARDED) {
            throw new IllegalStateException("expected STALE_DISCARDED for the old source write, got " + outcome);
        }
        verifyProbeMarker(level, injected.chunkX(), injected.chunkZ(), injected.marker(), false);
    }

    /**
     * Schedules a real Moonrise write carrying a unique marker and waits until it reaches the
     * commit boundary. The caller owns the returned gate and must release it.
     */
    static InjectedWrite injectCaptureWrite(ServerLevel level, LoomRegionCheckpoint.Capture capture, String marker) {
        return injectCaptureWrite(level, capture, marker, capture.epoch());
    }

    static InjectedWrite injectCaptureWrite(ServerLevel level, LoomRegionCheckpoint.Capture capture, String marker,
                                            long expectedEpoch) {
        CompoundTag chunks = capture.data().getCompound("Chunks").orElseThrow();
        long packed = chunks.keySet().stream().mapToLong(Long::parseLong).min().orElseThrow();
        int chunkX = ChunkPos.getX(packed);
        int chunkZ = ChunkPos.getZ(packed);
        CompoundTag chunk = chunks.getCompound(Long.toString(packed)).orElseThrow().getCompound("Chunk").orElseThrow();
        long currentEpoch = LoomWriteFence.capture(level, chunkX, chunkZ);
        if (currentEpoch <= 0 || expectedEpoch <= 0) {
            throw new IllegalStateException("probe requires an active local epoch and a positive queued-write epoch");
        }
        return injectWrite(level, chunkX, chunkZ, chunk, expectedEpoch, marker);
    }

    static InjectedWrite injectWrite(ServerLevel level, int chunkX, int chunkZ, CompoundTag chunk,
                                     long epoch, String marker) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("probe write epoch must be positive");
        }
        LoomWriteFence.CommitGate gate = LoomWriteFence.armProbeGate(level, chunkX, chunkZ, epoch);
        boolean observed = false;
        try {
            CompoundTag stale = chunk.copy();
            stale.putString(PROBE_MARKER_TAG, marker);
            LoomWriteFence.withProbeWriteEpoch(epoch, () -> {
                MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, stale,
                        MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, Priority.NORMAL);
                return null;
            });
            if (!gate.awaitEntered(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("probe write did not reach the Moonrise commit boundary");
            }
            observed = true;
            return new InjectedWrite(chunkX, chunkZ, epoch, marker, gate);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for the probe write", exception);
        } finally {
            if (!observed) {
                LoomWriteFence.abandonProbeGate(gate);
            }
        }
    }

    /** Reads the unique probe marker directly from the RegionFile, bypassing in-memory IO tasks. */
    static void verifyProbeMarker(ServerLevel level, int chunkX, int chunkZ, String marker, boolean expectedPresent) {
        LoomRegionRestore.drain(level);
        CompoundTag onDisk = readChunkFromDisk(level, chunkX, chunkZ);
        if (onDisk == null) {
            if (expectedPresent) {
                throw new IllegalStateException("no chunk data on disk for the probe marker at " + chunkX + "," + chunkZ);
            }
            return;
        }
        String actual = onDisk.getStringOr(PROBE_MARKER_TAG, "");
        if (expectedPresent ? !marker.equals(actual) : marker.equals(actual)) {
            throw new IllegalStateException("probe marker " + (expectedPresent ? "missing from" : "leaked to")
                    + " disk at " + chunkX + "," + chunkZ);
        }
    }

    static CompoundTag readChunkFromDisk(ServerLevel level, int chunkX, int chunkZ) {
        MoonriseRegionFileIO.RegionDataController controller = MoonriseRegionFileIO.getControllerFor(
                level, MoonriseRegionFileIO.RegionFileType.CHUNK_DATA);
        try {
            RegionFile regionFile = ((ChunkSystemRegionFileStorage) controller.getCache())
                    .moonrise$getRegionFileIfExists(chunkX, chunkZ);
            if (regionFile == null) {
                return null;
            }
            try (DataInputStream input = regionFile.getChunkDataInputStream(new ChunkPos(chunkX, chunkZ))) {
                return input == null ? null : NbtIo.read(input, NbtAccounter.create(MAX_READ_BYTES));
            }
        } catch (IOException exception) {
            throw new IllegalStateException("cannot read chunk " + chunkX + "," + chunkZ + " from disk", exception);
        }
    }

    /**
     * Runs the action on the Region scheduler and completes the returned future on a separate
     * thread afterwards, including for exceptional completion. Callers may therefore perform
     * blocking RPCs or probe gate waits in dependent stages without holding the Region lock.
     */
    static <T> CompletableFuture<T> scheduleCall(ServerLevel level, RegionPos region, Supplier<T> action) {
        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            level.chunkScheduler.schedule(region, () -> {
                T value = null;
                Throwable failure = null;
                try {
                    value = action.get();
                } catch (Throwable throwable) {
                    failure = throwable;
                }
                completeOffRegion(result, value, failure);
            });
        } catch (Throwable throwable) {
            completeOffRegion(result, null, throwable);
        }
        return result;
    }

    /**
     * Deadline-aware startup scheduling. Only a still-queued action may time out. Once admitted,
     * the action owns all cancellation decisions and the result waits for the scheduler's own
     * completion (after lock release). An expired queued callback later runs as a no-op.
     */
    static <T> CompletableFuture<T> scheduleCall(ServerLevel level, RegionPos region, long deadlineNanos,
                                                 Supplier<T> action) {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
            return CompletableFuture.failedFuture(new IllegalStateException("Region action admission deadline exceeded"));
        }
        final int queued = 0;
        final int started = 1;
        final int expired = 2;
        AtomicInteger state = new AtomicInteger(queued);
        AtomicReference<T> value = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CompletableFuture<T> result = new CompletableFuture<>();
        final CompletableFuture<Void> scheduled;
        try {
            scheduled = level.chunkScheduler.schedule(region, () -> {
                if (!state.compareAndSet(queued, started)) {
                    return;
                }
                try {
                    if (deadlineNanos - System.nanoTime() <= 0L) {
                        throw new IllegalStateException("Region action admission deadline exceeded");
                    }
                    value.set(action.get());
                } catch (Throwable throwable) {
                    failure.set(throwable);
                }
            });
        } catch (Throwable throwable) {
            return CompletableFuture.failedFuture(throwable);
        }
        scheduled.whenComplete((ignored, schedulerFailure) -> {
            Throwable actionFailure = failure.get();
            if (schedulerFailure != null) {
                if (actionFailure != null) {
                    schedulerFailure.addSuppressed(actionFailure);
                }
                actionFailure = schedulerFailure;
            }
            completeOffRegion(result, value.get(), actionFailure);
        });
        try {
            long timerRemaining = deadlineNanos - System.nanoTime();
            if (timerRemaining <= 0L && state.compareAndSet(queued, expired)) {
                result.completeExceptionally(new IllegalStateException("Region action admission deadline exceeded"));
            } else if (timerRemaining > 0L) {
                CompletableFuture.runAsync(() -> {
                    if (state.compareAndSet(queued, expired)) {
                        result.completeExceptionally(new IllegalStateException("Region action admission deadline exceeded"));
                    }
                }, CompletableFuture.delayedExecutor(timerRemaining, TimeUnit.NANOSECONDS));
            }
        } catch (Throwable rejection) {
            if (state.compareAndSet(queued, expired)) {
                result.completeExceptionally(rejection);
            }
        }
        return result;
    }

    private static <T> void completeOffRegion(CompletableFuture<T> result, T value, Throwable failure) {
        T completedValue = value;
        Throwable completedFailure = failure;
        Runnable completion = () -> {
            if (completedFailure != null) {
                result.completeExceptionally(completedFailure);
            } else {
                result.complete(completedValue);
            }
        };
        try {
            COMPLETION_EXECUTOR.execute(completion);
        } catch (Throwable rejection) {
            // The dedicated executor is never shut down, but never fall back to completing on
            // the Region scheduler thread if it is unexpectedly unavailable.
            Thread fallback = new Thread(completion, "LoomCheckpointProbe-completion-fallback");
            fallback.setDaemon(true);
            try {
                fallback.start();
            } catch (Throwable fatal) {
                rejection.addSuppressed(fatal);
                // No thread can be started at all; fail the future instead of stranding it.
                result.completeExceptionally(rejection);
            }
        }
    }

    public static CompletableFuture<Void> loadAndHold(ServerLevel level, RegionPos region, long ticket) {
        // moonrise$loadChunksAsync is Level-main-thread-only. Keep the thread hop inside this API
        // so console callers and asynchronous lease/RPC completions cannot violate that contract.
        return CompletableFuture.supplyAsync(() -> startLoadAndHold(level, region, ticket), level.levelThread)
                .thenCompose(loading -> loading);
    }

    private static CompletableFuture<Void> startLoadAndHold(ServerLevel level, RegionPos region, long ticket) {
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

    public static CompletableFuture<Void> release(ServerLevel level, RegionPos region, long ticket) {
        return scheduleCall(level, region, () -> {
            LoomWriteFence.releaseProbeGate();
            int ticketLevel = ChunkTaskScheduler.getTicketLevel(ChunkStatus.FULL);
            ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
            for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                    manager.removeTicketAtLevel(ChunkTaskScheduler.CHUNK_LOAD, new ChunkPos(x, z), ticketLevel, ticket);
                }
            }
            manager.processTicketUpdates();
            return null;
        });
    }

    record InjectedWrite(int chunkX, int chunkZ, long epoch, String marker, LoomWriteFence.CommitGate gate) {
    }

    private record Session(LoomRegionCheckpoint.Capture capture, LoomCheckpointFixture fixture) {
    }
}
