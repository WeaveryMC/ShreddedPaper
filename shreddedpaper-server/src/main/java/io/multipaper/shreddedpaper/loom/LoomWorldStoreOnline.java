package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.concurrentutil.util.Priority;
import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import io.papermc.paper.configuration.GlobalConfiguration;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.TicketStorage;
import org.slf4j.Logger;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Online WorldStore write-through and startup recovery for configured owned Regions.
 *
 * <p>The journal carries CHUNK_DATA, ENTITY_DATA and POI_DATA payloads for ordinary Moonrise
 * writes. It is intentionally fail-closed: startup requires the configured Regions to be
 * unloaded, compares local Anvil data with the journal, and materializes only missing or stale
 * chunk payloads. Player data, level metadata, plugin state and snapshot-only journals are not
 * supported by this step.</p>
 */
public final class LoomWorldStoreOnline {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final Object[] LOCKS = new Object[256];
    private static final ExecutorService RESTORE_READ_EXECUTOR = Executors.newFixedThreadPool(8, runnable -> {
        Thread thread = new Thread(runnable, "loom-worldstore-restore-read");
        thread.setDaemon(true);
        return thread;
    });
    private static final Map<ChunkKey, Long> HEADS = new ConcurrentHashMap<>();
    private static final Map<ChunkKey, byte[]> DIGESTS = new ConcurrentHashMap<>();
    private static final Map<ChunkKey, Boolean> UNCONFIRMED = new ConcurrentHashMap<>();
    private static final AtomicBoolean ENABLED = new AtomicBoolean();
    private static final AtomicBoolean RESTORING = new AtomicBoolean();
    // Keep one stalled authority call from pinning a Moonrise IO worker past the
    // player keepalive window; the configured value remains the upper bound.
    static final int MAX_ONLINE_COMMIT_RPC_TIMEOUT_MILLIS = 15_000;
    static final int STARTUP_RESTORE_MAX_ATTEMPTS = 3;
    private static final long STARTUP_RESTORE_RETRY_DELAY_MILLIS = 500L;
    private static final AtomicBoolean STARTUP_FAILED = new AtomicBoolean();
    private static volatile Set<RegionPos> configuredCenters = Set.of();
    private static volatile WorldStoreClient sharedClient;

    static {
        for (int i = 0; i < LOCKS.length; i++) {
            LOCKS[i] = new Object();
        }
    }

    private LoomWorldStoreOnline() {
    }

    /** Runs after levels load and before gameplay admission; validates fresh/restorable Regions. */
    static void startAfterLevels(MinecraftServer server, ShreddedPaperConfiguration.Loom config) {
        closeClient();
        STARTUP_FAILED.set(false);
        RegionId current = null;
        try {
            Set<RegionPos> centers = validateConfig(config);
            configuredCenters = centers;
            HEADS.clear();
            DIGESTS.clear();
            UNCONFIRMED.clear();
            ENABLED.set(false);
            long deadline = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(config.worldStoreAutoRestoreTimeoutMillis);
            final long restoreStarted = System.nanoTime();
            // A center tick can mutate any chunk in its 3x3 footprint. Restore and track every
            // footprint Region so the journal covers boundary writes as well as the center itself.
            Set<RegionPos> targetsCenters = footprintCenters(centers);
            Map<RegionId, ServerLevel> targets = LoomWorldStoreAutoSave.resolveTargets(
                    server.getAllLevels(), targetsCenters, "online WorldStore startup");
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_RESTORE_BEGIN targets={} centers={}", targets.size(), targetsCenters);
            for (var entry : targets.entrySet()) {
                current = entry.getKey();
                requireBudget(deadline);
                final long regionStarted = System.nanoTime();
                restoreRegionWithRetry(entry.getValue(), current, config, deadline);
                LOGGER.info("LOOM_WORLDSTORE_ONLINE_RESTORE_REGION world={} region={},{} duration_ms={} total_ms={}",
                        current.world(), current.x(), current.z(), millisSince(regionStarted), millisSince(restoreStarted));
                requireBudget(deadline);
            }
            current = null;
            // Enable online write-through before tickets are activated: activating persistent tickets
            // can load and generate ticketed chunks, and every local write from that point must go
            // through the WorldStore online path (ENABLED was false during the restore loop and
            // commitAtBoundary/UNCONFIRMED tracking are no-ops while false). RESTORING is already
            // false here; a failure in ticket activation falls into the catch below, which disables
            // ENABLED again and sets abnormalExit before READY.
            ENABLED.set(true);
            // Persistent tickets are activated only after every target Region was restored; the
            // ticketed chunks then load from the restored local files instead of making a Region
            // loaded before restoreRegion (which fails closed with "cannot rewrite a loaded Region").
            activateDeferredPersistentTickets(server);
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_READY targets={} chunkHeads={} restore_ms={}", targets.size(), HEADS.size(),
                    millisSince(restoreStarted));
            logMoonriseIoThreadAdvice(config);
        } catch (RuntimeException failure) {
            ENABLED.set(false);
            server.abnormalExit = true;
            if (current == null) {
                LOGGER.error("LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED error={}", failure.toString(), failure);
            } else {
                LOGGER.error("LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED world={} region={},{} error={}",
                        current.world(), current.x(), current.z(), failure.toString(), failure);
            }
            // Do not let a transient transport/keepalive failure escape as an uncaught startup
            // exception. Mark the exit abnormal, request an ordered halt, and let the server
            // unwind without ever reaching READY. Gameplay admission is skipped by the guard in
            // LoomGameplayAdmission while STARTUP_FAILED is set.
            markStartupFailed(server);
        }
    }

    static boolean startupFailed() {
        return STARTUP_FAILED.get();
    }

    /**
     * Explicit fail-closed startup outcome: no gameplay admission, no READY, abnormal exit and an
     * ordered shutdown request. Kept package-private so tests can prove the no-crash contract.
     */
    static void markStartupFailed(MinecraftServer server) {
        ENABLED.set(false);
        server.abnormalExit = true;
        STARTUP_FAILED.set(true);
        try {
            server.halt(false);
        } catch (RuntimeException haltFailure) {
            LOGGER.error("LOOM_WORLDSTORE_ONLINE_STARTUP_HALT_FAILED error={}", haltFailure.toString(), haltFailure);
        }
    }

    private static void restoreRegionWithRetry(ServerLevel level, RegionId id,
                                               ShreddedPaperConfiguration.Loom config, long deadlineNanos) {
        retryStartupRestore(id.world(), id.x(), id.z(), deadlineNanos,
                () -> restoreRegion(level, id, config, deadlineNanos));
    }

    /**
     * Bounded retry for the read-only phase of startup Region restore. A retry creates a fresh
     * RegionControlClient and WorldStoreClient (new gRPC channels), so a keepalive/transport
     * failure cannot poison the next attempt. Retry is only allowed before any local rewrite
     * starts; epoch and fencing checks are performed again by the fresh attempt.
     */
    static void retryStartupRestore(String world, int x, int z, long deadlineNanos, Runnable attempt) {
        for (int attemptNumber = 1; ; attemptNumber++) {
            requireBudget(deadlineNanos);
            try {
                attempt.run();
                return;
            } catch (RetryableStartupFailure failure) {
                if (attemptNumber >= STARTUP_RESTORE_MAX_ATTEMPTS) {
                    throw new IllegalStateException("online WorldStore startup restore failed after "
                            + STARTUP_RESTORE_MAX_ATTEMPTS + " attempts for " + world + " " + x + "," + z,
                            failure.getCause());
                }
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    throw new IllegalStateException("online WorldStore startup timed out after retryable failure for "
                            + world + " " + x + "," + z, failure.getCause());
                }
                long delay = Math.min(STARTUP_RESTORE_RETRY_DELAY_MILLIS * attemptNumber,
                        TimeUnit.NANOSECONDS.toMillis(remaining));
                LOGGER.warn("LOOM_WORLDSTORE_ONLINE_RESTORE_RETRY world={} region={},{} attempt={} maxAttempts={} delayMs={} error={}",
                        world, x, z, attemptNumber, STARTUP_RESTORE_MAX_ATTEMPTS, delay,
                        failure.getCause().toString());
                try {
                    TimeUnit.MILLISECONDS.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("online WorldStore startup restore interrupted while retrying "
                            + world + " " + x + "," + z, interrupted);
                }
            }
        }
    }

    static boolean isRetryableStartupFailure(Throwable failure) {
        Status.Code code = Status.fromThrowable(failure).getCode();
        return code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED;
    }

    static final class RetryableStartupFailure extends RuntimeException {
        RetryableStartupFailure(RuntimeException cause) {
            super(cause.toString(), cause);
        }
    }

    /**
     * Whether persistent chunk tickets must wait for the online WorldStore restore. Only the
     * online WorldStore startup rewrites Regions after level load; other modes keep the vanilla
     * ticket activation point in {@code MinecraftServer.prepareLevel}.
     */
    static boolean shouldDeferPersistentTicketActivation(ShreddedPaperConfiguration.Loom config) {
        return config != null && config.enabled && config.worldStoreEnabled;
    }

    /**
     * Called from {@code MinecraftServer.prepareLevel} before the vanilla
     * {@code TicketStorage.activateAllDeactivatedTickets()}. With online WorldStore the restored
     * {@code chunk_tickets} SavedData stays in the allowlist and its tickets stay deactivated until
     * {@link #activateDeferredPersistentTickets(MinecraftServer)} runs after the Region restore.
     */
    public static boolean shouldDeferPersistentTicketActivation(ServerLevel level) {
        final ShreddedPaperConfiguration.Loom config;
        try {
            config = ShreddedPaperConfiguration.get().loom;
        } catch (RuntimeException failure) {
            return false;
        }
        if (!shouldDeferPersistentTicketActivation(config)) {
            return false;
        }
        if (level != null) {
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_DEFERRED world={}", WorldUtil.getWorldName(level));
        }
        return true;
    }

    /**
     * Applies the deferred persistent chunk tickets after all online WorldStore Regions were
     * restored and before READY/gameplay admission. A failure fails startup closed; tickets are
     * not applied to a half-restored world.
     */
    static void activateDeferredPersistentTickets(MinecraftServer server) {
        activateDeferredPersistentTickets(server.getAllLevels());
    }

    /**
     * Package-visible core: persistent tickets must only be activated while online write-through
     * is enabled, otherwise ticketed-chunk loads/generation during activation would escape the
     * WorldStore journal (and could reproduce the local-only chunk failure on the next failover).
     */
    static void activateDeferredPersistentTickets(Iterable<ServerLevel> levels) {
        if (!ENABLED.get()) {
            throw new IllegalStateException(
                    "deferred persistent chunk tickets may only be activated after online WorldStore restore is enabled");
        }
        for (ServerLevel level : levels) {
            final TicketStorage savedTickets;
            try {
                savedTickets = level.getDataStorage().get(TicketStorage.TYPE);
            } catch (RuntimeException failure) {
                throw new IllegalStateException("failed to read deferred persistent chunk tickets for "
                        + WorldUtil.getWorldName(level), failure);
            }
            try {
                if (savedTickets != null) {
                    savedTickets.activateAllDeactivatedTickets();
                }
            } catch (RuntimeException failure) {
                throw new IllegalStateException("failed to activate deferred persistent chunk tickets for "
                        + WorldUtil.getWorldName(level), failure);
            }
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_ACTIVATED world={}", WorldUtil.getWorldName(level));
        }
    }

    /** Logs one-time configuration hints without changing Moonrise defaults or failing startup. */
    private static void logMoonriseIoThreadAdvice(ShreddedPaperConfiguration.Loom config) {
        try {
            int configured = GlobalConfiguration.get().chunkSystem.ioThreads;
            int effective = Math.max(1, configured);
            if (effective < 4) {
                LOGGER.warn("Loom online WorldStore is using {} Moonrise I/O thread(s); set chunk-system.io-threads"
                        + " in config/paper-global.yml to at least 4 (and worker-threads for the host core count)"
                        + " to parallelize chunk save/shutdown writes", effective);
            }
            if (shouldWarnBatchIoThreads(effective, config.worldStoreBatchCommitEnabled)) {
                LOGGER.warn("Loom WorldStore batch commit is enabled but only {} Moonrise I/O thread is active;"
                        + " batching requires chunk-system.io-threads >= 2 (4+ recommended) to collect entries",
                        effective);
            }
            if (config.worldStoreBatchCommitEnabled) {
                LOGGER.info("LOOM_WORLDSTORE_ONLINE_BATCH_LAYOUT same-Region same-type writes are serialized by"
                        + " Moonrise AreaDependentQueue (32x32-chunk Area; an 8x8 Region fits inside one Area);"
                        + " batches can only combine concurrent CHUNK/ENTITY/POI types or multi-threaded writers,"
                        + " so mostly single-entry batches are expected");
            }
        } catch (RuntimeException ignored) {
            // Global configuration is optional in focused tests; advice must never fail startup.
        }
    }

    /** Package-visible for focused configuration tests; the warning itself is logged at startup. */
    static boolean shouldWarnBatchIoThreads(int effectiveIoThreads, boolean batchEnabled) {
        return batchEnabled && effectiveIoThreads < 2;
    }

    private static Set<RegionPos> footprintCenters(Set<RegionPos> centers) {
        Set<RegionPos> expanded = new LinkedHashSet<>();
        for (RegionPos center : centers) {
            for (int dx = -1; dx <= 1; dx++) {
                for (int dz = -1; dz <= 1; dz++) {
                    expanded.add(new RegionPos(Math.addExact(center.x, dx), Math.addExact(center.z, dz)));
                }
            }
        }
        return Set.copyOf(expanded);
    }

    static Set<RegionPos> validateConfig(ShreddedPaperConfiguration.Loom config) {
        if (!config.worldStoreEnabled) {
            throw new IllegalStateException("online WorldStore is not enabled");
        }
        if (!config.enabled) {
            throw new IllegalArgumentException("loom.world-store-enabled requires loom.enabled=true");
        }
        if (config.worldStoreProbeEnabled || config.tickProbeEnabled || config.checkpointProbeEnabled
                || config.migrationProbeEnabled) {
            throw new IllegalArgumentException("online WorldStore cannot be combined with probe modes");
        }
        if (RegionPos.REGION_SIZE != 8 || RegionPos.REGION_SHIFT != 3) {
            throw new IllegalArgumentException("online WorldStore requires an 8x8 Region");
        }
        if (config.nodeId == null || config.nodeId.isBlank()) {
            throw new IllegalArgumentException("loom.node-id is required for online WorldStore");
        }
        if (config.ownedRegions == null || config.ownedRegions.isEmpty()) {
            throw new IllegalArgumentException("online WorldStore requires a non-empty loom.owned-regions allowlist");
        }
        if (config.worldStoreAutoRestoreTimeoutMillis <= 0) {
            throw new IllegalArgumentException("online WorldStore startup budget must be positive");
        }
        if (config.worldStoreAutoSaveIntervalMillis != 0
                || config.worldStoreAutoSaveRegions != null && !config.worldStoreAutoSaveRegions.isEmpty()
                || config.worldStoreAutoRestoreRegions != null && !config.worldStoreAutoRestoreRegions.isEmpty()) {
            throw new IllegalArgumentException("online WorldStore does not use the probe auto-save/auto-restore settings");
        }
        if (config.rpcTimeoutMillis <= 0 || config.leaseDurationMillis <= 0) {
            throw new IllegalArgumentException("online WorldStore requires positive RPC and lease durations");
        }
        if (config.worldStoreBatchMaxEntries < 1
                || config.worldStoreBatchMaxEntries > LoomWorldStoreBatchCommitter.MAX_BATCH_ENTRIES) {
            throw new IllegalArgumentException("loom.world-store-batch-max-entries must be 1.."
                    + LoomWorldStoreBatchCommitter.MAX_BATCH_ENTRIES);
        }
        if (config.worldStoreBatchMaxDelayMillis < 0 || config.worldStoreBatchMaxDelayMillis > 100) {
            throw new IllegalArgumentException("loom.world-store-batch-max-delay-millis must be 0..100");
        }
        if (config.worldStoreBatchMaxAttempts < 1
                || config.worldStoreBatchMaxAttempts > LoomWorldStoreBatchCommitter.MAX_BATCH_ATTEMPTS) {
            throw new IllegalArgumentException("loom.world-store-batch-max-attempts must be 1.."
                    + LoomWorldStoreBatchCommitter.MAX_BATCH_ATTEMPTS);
        }
        Set<RegionPos> centers = LoomWorldStoreAutoSave.parseRegions(config.ownedRegions, "loom.owned-regions");
        if (centers.isEmpty()) {
            throw new IllegalArgumentException("online WorldStore requires at least one owned Region");
        }
        return centers;
    }

    private static void restoreRegion(ServerLevel level, RegionId id, ShreddedPaperConfiguration.Loom config,
                                      long deadlineNanos) {
        final long regionStarted = System.nanoTime();
        RegionPos region = new RegionPos(id.x(), id.z());
        boolean loaded = hasLoadedChunks(level, region);
        boolean writeStarted = false;
        final Map<ChunkKey, byte[]> pendingDigests = new ConcurrentHashMap<>();
        Duration rpcTimeout = Duration.ofMillis(config.rpcTimeoutMillis);
        try (RegionControlClient control = new RegionControlClient(config.sidecarAddress, config.nodeId,
                Duration.ofMillis(config.leaseDurationMillis), rpcTimeout);
             WorldStoreClient journal = new WorldStoreClient(config.sidecarAddress, config.nodeId, rpcTimeout)) {
            Lease lease = acquireLease(control, id, config, deadlineNanos);
            lease = ensureFreshStartupLease(control, id, lease, config, deadlineNanos);
            final long acquireMs = millisSince(regionStarted);
            final long readStarted = System.nanoTime();
            LoomRegionRuntime runtime = LoomRegionRuntime.get();
            if (runtime == null) {
                throw new IllegalStateException("online WorldStore startup requires the Loom Region runtime");
            }
            runtime.adoptStartupLease(id, lease);
            long epoch = lease.epoch();
            WorldStoreClient.RegionHead regionHead = journal.readRegionHead(id, epoch);
            if (regionHead.snapshotSequence() > 0) {
                throw new IllegalStateException("online WorldStore restore does not support Region snapshots");
            }
            if (regionHead.regionSequence() == 0) {
                if (localRegionHasData(level, region)) {
                    throw new IllegalStateException("local Region has persisted data without WorldStore history");
                }
                LOGGER.info("LOOM_WORLDSTORE_ONLINE_RESTORE_EMPTY world={} region={},{} acquire_ms={} duration_ms={}",
                        WorldUtil.getWorldName(level), id.x(), id.z(), acquireMs, millisSince(regionStarted));
                return;
            }
            WorldStoreClient.RegionChunkHeads listed = journal.listRegionChunkHeads(id, epoch);
            if (listed.regionSequence() != regionHead.regionSequence()
                    || listed.snapshotSequence() != regionHead.snapshotSequence()) {
                throw new IllegalStateException("WorldStore Region head changed during startup restore");
            }
            Map<ChunkKey, Long> storedHeads = new HashMap<>();
            for (WorldStoreClient.ChunkHeadInfo head : listed.chunks()) {
                ChunkKey key = new ChunkKey(WorldUtil.getWorldName(level), head.chunkX(), head.chunkZ(), head.type());
                storedHeads.put(key, head.sequence());
            }
            final long readMs = millisSince(readStarted);
            final long chunksStarted = System.nanoTime();
            List<PendingRestore> pending = Collections.synchronizedList(new ArrayList<>());
            String world = WorldUtil.getWorldName(level);
            List<Callable<Void>> reads = new ArrayList<>();
            for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
                final int chunkX = x;
                for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                    final int chunkZ = z;
                    for (WorldStoreClient.ChunkType type : WorldStoreClient.ChunkType.values()) {
                        final WorldStoreClient.ChunkType chunkType = type;
                        reads.add(() -> {
                            ChunkKey key = new ChunkKey(world, chunkX, chunkZ, chunkType);
                            Long sequence = storedHeads.get(key);
                            MoonriseRegionFileIO.RegionFileType fileType = fileType(chunkType);
                            CompoundTag local = readLocal(level, chunkX, chunkZ, fileType);
                            if (sequence == null) {
                                if (local != null) {
                                    throw new IllegalStateException("local " + fileType
                                            + " data is missing from WorldStore at " + chunkX + "," + chunkZ);
                                }
                                return null;
                            }
                            WorldStoreClient.StoredChunk stored = journal.readChunk(id, chunkX, chunkZ, chunkType, epoch);
                            if (stored.sequence() != sequence) {
                                throw new IllegalStateException("WorldStore chunk head changed during startup restore at "
                                        + chunkX + "," + chunkZ + " type=" + chunkType);
                            }
                            byte[] storedPayload = stored.payload();
                            pendingDigests.put(key, digest(storedPayload));
                            CompoundTag payload = fileType == MoonriseRegionFileIO.RegionFileType.CHUNK_DATA
                                    ? LoomWorldStoreCodec.decodePayload(storedPayload, chunkX, chunkZ)
                                    : LoomWorldStoreCodec.decodeComponentPayload(storedPayload);
                            if (local == null || !local.equals(payload)) {
                                pending.add(new PendingRestore(chunkX, chunkZ, fileType, payload));
                            }
                            return null;
                        });
                    }
                }
            }
            renewLease(control, id, epoch, config);
            List<Future<Void>> results;
            try {
                results = RESTORE_READ_EXECUTOR.invokeAll(reads);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("online WorldStore startup restore interrupted", interrupted);
            }
            for (Future<Void> result : results) {
                try {
                    result.get();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("online WorldStore startup restore interrupted", interrupted);
                } catch (ExecutionException failed) {
                    Throwable cause = failed.getCause();
                    if (cause instanceof RuntimeException runtimeFailure) {
                        throw runtimeFailure;
                    }
                    throw new IllegalStateException("online WorldStore startup restore failed", cause);
                }
            }
            renewLease(control, id, epoch, config);
            final long chunksMs = millisSince(chunksStarted);
            final long rewriteStarted = System.nanoTime();
            if (!pending.isEmpty()) {
                if (loaded) {
                    throw new IllegalStateException("online WorldStore startup cannot rewrite a loaded Region "
                            + id.x() + "," + id.z() + "; unload it or make the local files match the journal");
                }
                writeStarted = true;
                if (!RESTORING.compareAndSet(false, true)) {
                    throw new IllegalStateException("another online WorldStore restore is active");
                }
                try {
                    for (PendingRestore restore : pending) {
                        MoonriseRegionFileIO.scheduleSave(level, restore.x(), restore.z(), restore.data(),
                                restore.type(), Priority.HIGHEST);
                    }
                    LoomRegionRestore.drain(level);
                } finally {
                    RESTORING.set(false);
                }
                for (PendingRestore restore : pending) {
                    CompoundTag actual = readLocal(level, restore.x(), restore.z(), restore.type());
                    if (!restore.data().equals(actual)) {
                        throw new IllegalStateException("rewritten local " + restore.type() + " data did not match WorldStore at "
                                + restore.x() + "," + restore.z());
                    }
                }
            }
            commitStartupRegion(storedHeads, pendingDigests);
            LOGGER.info("LOOM_WORLDSTORE_ONLINE_RESTORED world={} region={},{} heads={} rewritten={}"
                            + " acquire_ms={} read_ms={} chunks_ms={} rewrite_ms={} duration_ms={}",
                    world, id.x(), id.z(), storedHeads.size(), pending.size(), acquireMs, readMs, chunksMs,
                    millisSince(rewriteStarted), millisSince(regionStarted));
        } catch (RuntimeException failure) {
            if (!writeStarted && isRetryableStartupFailure(failure)) {
                throw new RetryableStartupFailure(failure);
            }
            throw failure;
        }
    }

    /** Commits a fully successful startup Region read: heads and digests become visible together. */
    static void commitStartupRegion(Map<ChunkKey, Long> heads, Map<ChunkKey, byte[]> digests) {
        HEADS.putAll(heads);
        DIGESTS.putAll(digests);
    }

    private static long millisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    private static byte[] digest(byte[] payload) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(payload);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static Lease ensureFreshStartupLease(RegionControlClient control, RegionId id, Lease lease,
                                                 ShreddedPaperConfiguration.Loom config, long deadlineNanos) {
        long minimumRemaining = Math.max(1000L, config.leaseDurationMillis / 2L);
        while (true) {
            requireBudget(deadlineNanos);
            if (lease.expiresAt().isAfter(Instant.now().plusMillis(minimumRemaining))) {
                return lease;
            }
            try {
                Lease renewed = control.renew(id, lease.epoch());
                if (renewed.epoch() == lease.epoch() && renewed.owner().equals(config.nodeId)
                        && renewed.state() == Lease.State.LEADER
                        && renewed.expiresAt().isAfter(Instant.now())) {
                    return renewed;
                }
            } catch (StatusRuntimeException exception) {
                Status.Code code = exception.getStatus().getCode();
                if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED
                        && code != Status.Code.FAILED_PRECONDITION && code != Status.Code.ABORTED) {
                    throw exception;
                }
            }
            // The old lease expired (or cannot be renewed); acquire a fresh lease/epoch instead.
            lease = acquireLease(control, id, config, deadlineNanos);
        }
    }

    private static Lease acquireLease(RegionControlClient control, RegionId id,
                                      ShreddedPaperConfiguration.Loom config, long deadlineNanos) {
        boolean forceAttempted = false;
        while (true) {
            requireBudget(deadlineNanos);
            try {
                Lease lease = control.acquire(id);
                if (lease.epoch() <= 0L || !lease.owner().equals(config.nodeId) || lease.state() != Lease.State.LEADER
                        || !lease.expiresAt().isAfter(Instant.now())) {
                    throw new IllegalStateException("online WorldStore startup did not acquire a current leader lease");
                }
                return lease;
            } catch (StatusRuntimeException exception) {
                Status.Code code = exception.getStatus().getCode();
                boolean retryable = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                        || code == Status.Code.FAILED_PRECONDITION || code == Status.Code.ABORTED;
                if (!retryable) {
                    throw exception;
                }
                if (!forceAttempted && (code == Status.Code.FAILED_PRECONDITION || code == Status.Code.ABORTED)) {
                    forceAttempted = true;
                    try {
                        final long forceStarted = System.nanoTime();
                        Lease forced = control.forceHandoff(id);
                        final long forceMs = millisSince(forceStarted);
                        if (forced.epoch() > 0L && forced.owner().equals(config.nodeId)
                                && forced.state() == Lease.State.LEADER && forced.expiresAt().isAfter(Instant.now())) {
                            LOGGER.info("LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF world={} region={},{} epoch={} owner={} duration_ms={}",
                                    id.world(), id.x(), id.z(), forced.epoch(), forced.owner(), forceMs);
                            return forced;
                        }
                    } catch (StatusRuntimeException ignored) {
                        // Placement policy may be disabled or assign this Region to another node; keep the normal retry loop.
                    }
                }
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    throw new IllegalStateException("online WorldStore startup timed out waiting for the Region lease", exception);
                }
                try {
                    TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(250)));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("online WorldStore startup interrupted while waiting for the Region lease",
                            interrupted);
                }
            }
        }
    }

    private static void renewLease(RegionControlClient control, RegionId id, long epoch,
                                   ShreddedPaperConfiguration.Loom config) {
        Lease renewed = control.renew(id, epoch);
        if (renewed.epoch() != epoch || !renewed.owner().equals(config.nodeId)
                || renewed.state() != Lease.State.LEADER || !renewed.expiresAt().isAfter(Instant.now())) {
            throw new IllegalStateException("online WorldStore startup lost its Region lease");
        }
    }

    private static boolean hasLoadedChunks(ServerLevel level, RegionPos region) {
        ChunkHolderManager manager = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler().chunkHolderManager;
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                if (level.getChunkSource().getChunkAtIfCachedImmediately(x, z) != null) {
                    return true;
                }
                NewChunkHolder holder = manager.getChunkHolder(x, z);
                if (holder != null && (holder.getCurrentChunk() != null || holder.getEntityChunk() != null
                        || holder.getPoiChunk() != null)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean localRegionHasData(ServerLevel level, RegionPos region) {
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                for (MoonriseRegionFileIO.RegionFileType type : MoonriseRegionFileIO.RegionFileType.values()) {
                    if (readLocal(level, x, z, type) != null) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static CompoundTag readLocal(ServerLevel level, int x, int z,
                                         MoonriseRegionFileIO.RegionFileType type) {
        try {
            return LoomPersistedRegionReader.read(level, x, z, type);
        } catch (IOException exception) {
            throw new IllegalStateException("cannot read local " + type + " data at " + x + "," + z, exception);
        }
    }

    /**
     * Called from Moonrise's real commit boundary for every chunk payload type. Suppressed while
     * startup recovery is materializing local files, and ignored for Regions this node does not own.
     */
    public static void commitAtBoundary(ServerLevel level, int chunkX, int chunkZ,
                                        MoonriseRegionFileIO.RegionFileType fileType, long epoch,
                                        CompoundTag data) throws IOException {
        commitAtBoundary(WorldUtil.getWorldName(level), chunkX, chunkZ, fileType, epoch, data);
    }

    /**
     * Version-independent online commit entry shared by Moonrise and focused tests. The runtime
     * authorizer checks the local lease before this method; the shared authority revalidates the
     * same lease and epoch inside CommitChunk/CommitBatch's {@code WithWritableLease}.
     */
    static void commitAtBoundary(String world, int chunkX, int chunkZ,
                                 MoonriseRegionFileIO.RegionFileType fileType, long epoch,
                                 CompoundTag data) throws IOException {
        if (!ENABLED.get() || RESTORING.get() || data == null) {
            return;
        }
        RegionPos region = RegionPos.forChunk(chunkX, chunkZ);
        WorldStoreClient.ChunkType type = chunkType(fileType);
        ChunkKey key = new ChunkKey(world, chunkX, chunkZ, type);
        if (epoch <= 0L) {
            if (configuredCenters.contains(region)) {
                UNCONFIRMED.put(key, Boolean.TRUE);
                throw new IOException("online WorldStore write requires an active Region lease epoch");
            }
            return;
        }
        // A 3x3 tick footprint can carry writes into neighboring Regions that are not listed
        // in owned-regions. Commit every fenced write; startup restore currently restores listed
        // centers only, so such neighbors rely on their local files plus journal conflict recovery
        // until whole-footprint restore/handoff lands.
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        RegionId regionId = new RegionId(world, region.x, region.z);
        try {
        WorldStoreClient client = client(config);
        byte[] payload = LoomWorldStoreCodec.encode(data);
        byte[] payloadDigest = digest(payload);
        byte[] knownDigest = DIGESTS.get(key);
        if (knownDigest != null && Arrays.equals(knownDigest, payloadDigest)
                && !UNCONFIRMED.containsKey(key)) {
            // The journal already holds this exact payload, so no CommitChunk is needed and no
            // new head version is allocated. The removed per-chunk AuthorizeWrite RPC used to
            // validate lease/epoch/expiry even on this unchanged path; keep an authoritative
            // read-only lease/epoch/expiry check before Moonrise finishes the local write.
            try {
                client.readRegionHead(regionId, epoch);
            } catch (StatusRuntimeException exception) {
                Status.Code code = exception.getStatus().getCode();
                if (code == Status.Code.FAILED_PRECONDITION) {
                    throw new LoomEpochTable.StaleWriteException(
                            "shared authority rejected stale unchanged online WorldStore write epoch "
                                    + epoch + " region " + regionId + ": " + exception.getStatus());
                }
                throw new IOException("WorldStore authority check failed: " + code, exception);
            } catch (RuntimeException exception) {
                throw new IOException("WorldStore authority check failed", exception);
            }
            UNCONFIRMED.remove(key);
            return;
        }
        synchronized (LOCKS[(key.hashCode() & Integer.MAX_VALUE) % LOCKS.length]) {
            long previous = HEADS.getOrDefault(key, 0L);
            if (config.worldStoreBatchCommitEnabled) {
                int maxEntries = Math.max(1, Math.min(config.worldStoreBatchMaxEntries,
                        LoomWorldStoreBatchCommitter.MAX_BATCH_ENTRIES));
                long windowNanos = TimeUnit.MILLISECONDS.toNanos(
                        Math.max(0L, Math.min(config.worldStoreBatchMaxDelayMillis, 100L)));
                try {
                    int maxAttempts = Math.max(1, Math.min(config.worldStoreBatchMaxAttempts,
                            LoomWorldStoreBatchCommitter.MAX_BATCH_ATTEMPTS));
                    long sequence = LoomWorldStoreBatchCommitter.commit(client, regionId, epoch,
                            chunkX, chunkZ, type, UUID.randomUUID(), previous, payload, maxEntries, windowNanos,
                            maxAttempts);
                    if (sequence <= previous) {
                        throw new IOException("WorldStore batch returned a non-advancing sequence " + sequence);
                    }
                    recordOnlineCommitted(key, world, region, chunkX, chunkZ, type, epoch, sequence, payloadDigest);
                    return;
                } catch (LoomWorldStoreBatchCommitter.RetryIndividuallyException retry) {
                    // The whole atomic batch rolled back on a sequence conflict. Retry this chunk
                    // alone through the existing conflict-recovery loop below; never discard it.
                }
            }
            for (int attempt = 0; attempt < 4; attempt++) {
                UUID operationId = UUID.randomUUID();
                try {
                    long sequence = client.commitChunk(regionId, chunkX, chunkZ, type, epoch, operationId,
                            previous, payload);
                    if (sequence <= previous) {
                        throw new IOException("WorldStore returned a non-advancing sequence " + sequence);
                    }
                    HEADS.put(key, sequence);
                    DIGESTS.put(key, payloadDigest);
                    UNCONFIRMED.remove(key);
                    LOGGER.info("LOOM_WORLDSTORE_ONLINE_COMMITTED world={} region={},{} chunk={},{} type={} epoch={} sequence={}",
                            world, region.x, region.z, chunkX, chunkZ, type, epoch, sequence);
                    return;
                } catch (StatusRuntimeException exception) {
                    Status.Code code = exception.getStatus().getCode();
                    if (code == Status.Code.FAILED_PRECONDITION) {
                        // The authority rejected the lease/epoch at the storage boundary. This is
                        // the stale-write path: Moonrise discards the write without finishWrite,
                        // and it must not be retained as an unconfirmed retryable failure.
                        throw new LoomEpochTable.StaleWriteException(
                                "shared authority rejected stale online WorldStore write epoch " + epoch
                                        + " region " + regionId + ": " + exception.getStatus());
                    }
                    if (code == Status.Code.ABORTED) {
                        try {
                            WorldStoreClient.StoredChunk stored = client.readChunk(regionId, chunkX, chunkZ, type, epoch);
                            if (Arrays.equals(stored.payload(), payload)) {
                                HEADS.put(key, stored.sequence());
                                DIGESTS.put(key, payloadDigest);
                                UNCONFIRMED.remove(key);
                                return;
                            }
                            previous = stored.sequence();
                            HEADS.put(key, previous);
                            continue;
                        } catch (StatusRuntimeException readFailure) {
                            if (readFailure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                                previous = 0L;
                                HEADS.remove(key);
                                continue;
                            }
                            throw new IOException("WorldStore conflict recovery failed: " + readFailure.getStatus(), readFailure);
                        }
                    }
                    throw new IOException("WorldStore commit failed: " + code, exception);
                } catch (RuntimeException exception) {
                    throw new IOException("WorldStore commit failed", exception);
                }
            }
            throw new IOException("WorldStore commit did not converge after conflicts");
        }
        } catch (LoomEpochTable.StaleWriteException stale) {
            // A stale epoch is a definitive discard, not an unconfirmed write: keep the data out
            // of UNCONFIRMED so a later unrelated write is not forced to fail flush, and leave
            // HEADS/DIGESTS untouched because the server head did not advance.
            throw stale;
        } catch (IOException | RuntimeException failure) {
            UNCONFIRMED.put(key, Boolean.TRUE);
            if (failure instanceof IOException io) {
                throw io;
            }
            throw new IOException("WorldStore commit failed", failure);
        }
    }

    private static void recordOnlineCommitted(ChunkKey key, String world, RegionPos region, int chunkX, int chunkZ,
                                              WorldStoreClient.ChunkType type, long epoch, long sequence,
                                              byte[] payloadDigest) {
        HEADS.put(key, sequence);
        DIGESTS.put(key, payloadDigest);
        UNCONFIRMED.remove(key);
        LOGGER.info("LOOM_WORLDSTORE_ONLINE_COMMITTED world={} region={},{} chunk={},{} type={} epoch={} sequence={}",
                world, region.x, region.z, chunkX, chunkZ, type, epoch, sequence);
    }

    /** Records a failed fenced write even when it failed before reaching the WorldStore commit hook. */
    public static void noteUnconfirmed(ServerLevel level, int chunkX, int chunkZ,
                                       MoonriseRegionFileIO.RegionFileType failedType) {
        if (!ENABLED.get()) {
            return;
        }
        UNCONFIRMED.put(new ChunkKey(WorldUtil.getWorldName(level), chunkX, chunkZ, chunkType(failedType)), Boolean.TRUE);
    }

    /** Fails a Moonrise flush when any online WorldStore write for this world and payload type is unconfirmed. */
    public static void requireNoUnconfirmedWrites(ServerLevel level, MoonriseRegionFileIO.RegionFileType expectedType) {
        if (!ENABLED.get()) {
            return;
        }
        String world = WorldUtil.getWorldName(level);
        MinecraftServer server = level.getServer();
        requireNoUnconfirmedWrites(world, expectedType, server != null && server.hasStopped(), server);
    }

    /**
     * Normal flushes fail closed on unconfirmed writes. During server shutdown, failing out of
     * MoonriseRegionFileIO.flush aborts MinecraftServer.stopServer before executor shutdown and
     * onServerExit, which can wedge the process indefinitely. Keep the unconfirmed state and mark
     * the exit abnormal, but let shutdown complete so the failure is recorded and the process exits.
     */
    static void requireNoUnconfirmedWrites(String world, MoonriseRegionFileIO.RegionFileType expectedType,
                                           boolean stopping, MinecraftServer server) {
        int unconfirmed = 0;
        for (ChunkKey key : UNCONFIRMED.keySet()) {
            if (key.world().equals(world) && fileType(key.type()) == expectedType) {
                unconfirmed++;
            }
        }
        if (unconfirmed == 0) {
            return;
        }
        if (stopping) {
            LOGGER.error("LOOM_WORLDSTORE_SHUTDOWN_WITH_UNCONFIRMED world={} type={} writes={} action=continue_shutdown"
                    + " (normal flush still fails; exit marked abnormal)", world, expectedType, unconfirmed);
            if (server != null) {
                server.abnormalExit = true;
            }
            return;
        }
        throw new IllegalStateException("online WorldStore has unconfirmed " + expectedType
                + " writes for world " + world);
    }

    static int boundedOnlineRpcTimeoutMillis(int configuredMillis) {
        if (configuredMillis <= 0) {
            throw new IllegalArgumentException("rpc-timeout-millis must be positive");
        }
        return Math.min(configuredMillis, MAX_ONLINE_COMMIT_RPC_TIMEOUT_MILLIS);
    }

    private static WorldStoreClient client(ShreddedPaperConfiguration.Loom config) {
        WorldStoreClient current = sharedClient;
        if (current != null) {
            return current;
        }
        synchronized (LoomWorldStoreOnline.class) {
            current = sharedClient;
            if (current == null) {
                int effectiveTimeoutMillis = boundedOnlineRpcTimeoutMillis(config.rpcTimeoutMillis);
                if (effectiveTimeoutMillis != config.rpcTimeoutMillis) {
                    LOGGER.info("LOOM_WORLDSTORE_ONLINE_TIMEOUT configured_ms={} effective_ms={}",
                            config.rpcTimeoutMillis, effectiveTimeoutMillis);
                }
                current = new WorldStoreClient(config.sidecarAddress, config.nodeId,
                        Duration.ofMillis(effectiveTimeoutMillis));
                sharedClient = current;
            }
            return current;
        }
    }

    public static void close() {
        LoomWorldStoreBatchCommitter.logSummary("close");
        closeClient();
    }

    private static void closeClient() {
        WorldStoreClient current;
        synchronized (LoomWorldStoreOnline.class) {
            current = sharedClient;
            sharedClient = null;
        }
        if (current != null) {
            current.close();
        }
    }

    private static WorldStoreClient.ChunkType chunkType(MoonriseRegionFileIO.RegionFileType type) {
        return switch (type) {
            case CHUNK_DATA -> WorldStoreClient.ChunkType.CHUNK_DATA;
            case ENTITY_DATA -> WorldStoreClient.ChunkType.ENTITY_DATA;
            case POI_DATA -> WorldStoreClient.ChunkType.POI_DATA;
        };
    }

    private static MoonriseRegionFileIO.RegionFileType fileType(WorldStoreClient.ChunkType type) {
        return switch (type) {
            case CHUNK_DATA -> MoonriseRegionFileIO.RegionFileType.CHUNK_DATA;
            case ENTITY_DATA -> MoonriseRegionFileIO.RegionFileType.ENTITY_DATA;
            case POI_DATA -> MoonriseRegionFileIO.RegionFileType.POI_DATA;
        };
    }

    private static void requireBudget(long deadline) {
        if (deadline - System.nanoTime() <= 0L) {
            throw new IllegalStateException("online WorldStore startup exceeded its total time budget");
        }
    }

    record ChunkKey(String world, int x, int z, WorldStoreClient.ChunkType type) {
    }

    private record PendingRestore(int x, int z, MoonriseRegionFileIO.RegionFileType type, CompoundTag data) {
    }
}
