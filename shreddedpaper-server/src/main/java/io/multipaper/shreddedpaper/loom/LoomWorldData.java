package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionControlClient;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.server.MinecraftServer;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.LevelStorageSource;
import org.slf4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.io.Reader;

/**
 * Loom WorldData integration for the single per-server {@code level.dat}.
 *
 * <p>Publishing runs after the normal global/chunk save boundary has written the local file;
 * restoring runs before the world data file is first read. The local applied marker is validated
 * against the actual bytes and the authority receipt so a version match cannot hide local
 * corruption. This class does not cover SavedData {@code data/*.dat}, plugin state or chunk
 * payloads.</p>
 */
public final class LoomWorldData {
    static final String NAME = "level.dat";
    static final String MARKER_NAME = ".loom-world-data-level.properties";
    static final int FORMAT = 1;
    static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
    private static final Pattern CHECKSUM = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final Object PUBLISH_LOCK = new Object();
    private static final Object QUEUE_LOCK = new Object();
    private static final Object LEASE_LOCK = new Object();
    private static final ExecutorService PUBLISHER = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "LoomWorldData-publisher");
        thread.setDaemon(true);
        return thread;
    });
    private static final Map<String, PendingCapture> PENDING_CAPTURES = new LinkedHashMap<>();
    private static final Map<String, LoomWorldDataLeaseKeeper> LEASE_KEEPERS = new HashMap<>();
    private static boolean publishWorkerScheduled;
    private static long pendingPublishBytes;
    private static long coalescedPublishes;
    private static long rejectedPublishes;
    private static int maxQueuedPublishes;
    private static volatile CountDownLatch publishDrainGate;
    private static volatile boolean shuttingDown;
    private static PendingPublish pending;

    private LoomWorldData() {
    }

    /**
     * Runs in {@code Main} after the level access/lock exists but before {@code level.dat} is
     * first read (which is before DedicatedServer.loadLevel).
     */
    public static void restoreBeforeWorldLoad(LevelStorageSource.LevelStorageAccess access,
                                             ShreddedPaperConfiguration.Loom config) {
        if (config == null || !config.worldDataEnabled) {
            return;
        }
        try {
            restoreBeforeWorldLoad(access.getLevelPath(LevelResource.LEVEL_DATA_FILE), config);
        } catch (IOException failure) {
            throw new UncheckedIOException("Loom WorldData restore failed; refusing to read level.dat", failure);
        }
    }

    /** Package-visible path entry point used by the Main hook and focused tests. */
    static void restoreBeforeWorldLoad(Path levelDataFile, ShreddedPaperConfiguration.Loom config) throws IOException {
        if (config == null || !config.worldDataEnabled) {
            return;
        }
        final Settings settings;
        try {
            settings = Settings.from(config);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_CONFIG_INVALID world={} error={}", config.worldDataWorld, failure.toString());
            throw failure;
        }
        try {
            restoreLevelData(levelDataFile, settings);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    settings.world(), NAME, failure.toString(), failure);
            throw failure;
        }
    }

    /**
     * Called after {@code super.saveAllChunks} has written {@code level.dat}. The caller's thread
     * captures the exact bytes. Flush saves wait for the publication result; ordinary saves keep
     * the previous asynchronous publication ordering on one daemon thread.
     */
    public static boolean afterSaveAll(MinecraftServer server, ShreddedPaperConfiguration.Loom config,
                                       boolean flush) {
        return afterSaveAll(server, config, flush, true);
    }

    /**
     * @param savedChunks result of {@code super.saveAllChunks}; when false the normal save
     *                    already failed and no new level metadata is published (fail closed).
     */
    public static boolean afterSaveAll(MinecraftServer server, ShreddedPaperConfiguration.Loom config,
                                       boolean flush, boolean savedChunks) {
        if (config == null || !config.worldDataEnabled) {
            return true;
        }
        if (!savedChunks) {
            logSaveAllSkipped(config.worldDataWorld, flush);
            return false;
        }
        final Settings settings;
        try {
            settings = Settings.from(config);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=config_invalid error={}",
                    config.worldDataWorld, failure.toString());
            return false;
        }
        final Path levelDataFile = server.getWorldPath(LevelResource.LEVEL_DATA_FILE);
        return afterSaveAll(levelDataFile, settings, flush);
    }

    /** Package-visible path entry point used by DedicatedServer via the overload above and focused tests. */
    static boolean afterSaveAll(Path levelDataFile, ShreddedPaperConfiguration.Loom config,
                                boolean flush, boolean savedChunks) {
        if (config == null || !config.worldDataEnabled) {
            return true;
        }
        if (!savedChunks) {
            logSaveAllSkipped(config.worldDataWorld, flush);
            return false;
        }
        final Settings settings;
        try {
            settings = Settings.from(config);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=config_invalid error={}",
                    config.worldDataWorld, failure.toString());
            return false;
        }
        return afterSaveAll(levelDataFile, settings, flush);
    }

    private static boolean afterSaveAll(Path levelDataFile, Settings settings, boolean flush) {
        final byte[] payload;
        try {
            payload = readLevelDataFile(levelDataFile);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=local_read_failed error={}",
                    settings.world(), failure.toString());
            return false;
        }
        if (!flush) {
            return submitAsyncPublish(levelDataFile, payload, settings);
        }
        final long waitMillis = Math.max(1000L, settings.timeout().toMillis() * 8L);
        final CompletableFuture<Boolean> future = submitFlushPublish(levelDataFile, payload, settings);
        try {
            return future.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=flush_timeout timeoutMillis={}",
                    settings.world(), waitMillis);
            return false;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=flush_interrupted error={}",
                    settings.world(), failure.toString());
            return false;
        } catch (ExecutionException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=publisher_exception error={}",
                    settings.world(), failure.getCause() == null ? failure.toString() : failure.getCause().toString());
            return false;
        }
    }

    private static void logSaveAllSkipped(String world, boolean flush) {
        LOGGER.error("LOOM_WORLD_DATA_PUBLISH_SKIPPED world={} reason=save_all_failed flush={}", world, flush);
    }

    /** Queues a coalesced asynchronous publish; returns false if the bounded queue rejects it. */
    static boolean submitAsyncPublish(Path levelDataFile, byte[] payload, Settings settings) {
        return enqueueCapture(levelDataFile, payload, settings) != null;
    }

    /** Alias used by focused tests to retain the completion future for the latest capture. */
    static CompletableFuture<Boolean> submitAsyncPublishForTests(Path levelDataFile, byte[] payload, Settings settings) {
        final PendingCapture capture = enqueueCapture(levelDataFile, payload, settings);
        return capture == null ? CompletableFuture.completedFuture(false) : capture.completion;
    }

    /** Queues a flush capture and returns a future completed with the publish of the latest bytes. */
    static CompletableFuture<Boolean> submitFlushPublish(Path levelDataFile, byte[] payload, Settings settings) {
        final PendingCapture capture = enqueueCapture(levelDataFile, payload, settings);
        return capture == null ? CompletableFuture.completedFuture(false) : capture.completion;
    }

    private static PendingCapture enqueueCapture(Path levelDataFile, byte[] payload, Settings settings) {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=payload_size size={}",
                    settings.world(), payload == null ? -1 : payload.length);
            return null;
        }
        final String key = settings.sidecarAddress() + "\u0000" + settings.nodeId() + "\u0000"
                + settings.world() + "\u0000" + levelDataFile.toAbsolutePath().normalize();
        final byte[] captured = payload.clone();
        final PendingCapture capture;
        boolean scheduleWorker = false;
        synchronized (QUEUE_LOCK) {
            if (shuttingDown) {
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={} reason=shutting_down",
                        settings.world());
                return null;
            }
            final PendingCapture previous = PENDING_CAPTURES.get(key);
            final long nextBytes = pendingPublishBytes - (previous == null ? 0L : previous.payload.length)
                    + captured.length;
            if (previous == null && PENDING_CAPTURES.size() >= settings.maxPendingPublishes()) {
                rejectedPublishes++;
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={} reason=max_pending_publishes depth={} coalesced={} rejected={}",
                        settings.world(), PENDING_CAPTURES.size(), coalescedPublishes, rejectedPublishes);
                return null;
            }
            if (nextBytes > settings.maxPendingBytes()) {
                rejectedPublishes++;
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={} reason=max_pending_bytes pendingBytes={} nextBytes={} coalesced={} rejected={}",
                        settings.world(), pendingPublishBytes, nextBytes, coalescedPublishes, rejectedPublishes);
                return null;
            }
            final CompletableFuture<Boolean> completion = previous == null
                    ? new CompletableFuture<>() : previous.completion;
            if (previous != null) {
                coalescedPublishes++;
                LOGGER.info("LOOM_WORLD_DATA_PUBLISH_QUEUE_COALESCED world={} depth={} pendingBytes={} coalesced={}",
                        settings.world(), PENDING_CAPTURES.size(), nextBytes, coalescedPublishes);
            }
            capture = new PendingCapture(key, levelDataFile, captured, settings, completion);
            PENDING_CAPTURES.put(key, capture);
            pendingPublishBytes = nextBytes;
            maxQueuedPublishes = Math.max(maxQueuedPublishes, PENDING_CAPTURES.size());
            if (!publishWorkerScheduled) {
                publishWorkerScheduled = true;
                scheduleWorker = true;
            }
        }
        if (scheduleWorker) {
            try {
                PUBLISHER.execute(LoomWorldData::drainPublishQueue);
            } catch (RejectedExecutionException failure) {
                synchronized (QUEUE_LOCK) {
                    if (PENDING_CAPTURES.remove(key, capture)) {
                        pendingPublishBytes -= capture.payload.length;
                    }
                    publishWorkerScheduled = false;
                    rejectedPublishes++;
                }
                capture.completion.complete(false);
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=publisher_rejected error={}",
                        settings.world(), failure.toString());
                return null;
            }
        }
        return capture;
    }

    private static void drainPublishQueue() {
        awaitPublishDrainGate();
        for (;;) {
            final PendingCapture next;
            synchronized (QUEUE_LOCK) {
                if (PENDING_CAPTURES.isEmpty()) {
                    publishWorkerScheduled = false;
                    LOGGER.info("LOOM_WORLD_DATA_PUBLISH_QUEUE_EMPTY depth=0 pendingBytes=0 coalesced={} rejected={} maxDepth={}",
                            coalescedPublishes, rejectedPublishes, maxQueuedPublishes);
                    return;
                }
                final Iterator<Map.Entry<String, PendingCapture>> iterator = PENDING_CAPTURES.entrySet().iterator();
                final Map.Entry<String, PendingCapture> entry = iterator.next();
                next = entry.getValue();
                iterator.remove();
                pendingPublishBytes -= next.payload.length;
            }
            boolean result = false;
            try {
                result = publishLevelData(next.levelDataFile, next.payload, next.settings);
            } catch (Throwable failure) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=worker_exception error={}",
                        next.settings.world(), failure.toString());
            }
            next.completion.complete(result);
        }
    }

    private static void awaitPublishDrainGate() {
        final CountDownLatch gate = publishDrainGate;
        if (gate == null) {
            return;
        }
        try {
            gate.await();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
        }
    }

    /** Test-only gate that holds the publish worker before it drains the next queued capture. */
    static void setPublishDrainGateForTests(CountDownLatch gate) {
        publishDrainGate = gate;
    }

    static boolean awaitPublishQueueIdleForTests(long timeoutMillis) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMillis));
        while (true) {
            synchronized (QUEUE_LOCK) {
                if (!publishWorkerScheduled && PENDING_CAPTURES.isEmpty()) {
                    return true;
                }
            }
            if (deadline - System.nanoTime() <= 0L) {
                return false;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    static long coalescedPublishesForTests() {
        synchronized (QUEUE_LOCK) {
            return coalescedPublishes;
        }
    }

    static long rejectedPublishesForTests() {
        synchronized (QUEUE_LOCK) {
            return rejectedPublishes;
        }
    }

    static int maxQueuedPublishesForTests() {
        synchronized (QUEUE_LOCK) {
            return maxQueuedPublishes;
        }
    }

    static boolean publishLevelData(Path levelDataFile, byte[] payload, Settings settings) {
        synchronized (PUBLISH_LOCK) {
            try {
                return publishLocked(levelDataFile, payload, settings);
            } catch (RuntimeException failure) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=unexpected error={}",
                        settings.world(), failure.toString(), failure);
                return false;
            }
        }
    }

    private static boolean publishLocked(Path levelDataFile, byte[] payload, Settings settings) {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=payload_size size={}",
                    settings.world(), payload == null ? -1 : payload.length);
            return false;
        }
        final Path markerPath = markerPath(levelDataFile);
        final MarkerCheck marker = inspectMarker(markerPath, settings);
        if (marker.state() == MarkerState.INVALID) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=local_marker_invalid detail={}",
                    settings.world(), marker.reason());
            return false;
        }
        final String localChecksum = sha256Hex(payload);
        final Lease lease;
        try {
            lease = leaseKeeper(settings).ensureFresh();
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=lease_failed status={} error={}",
                    settings.world(), failure.getStatus().getCode(), failure.getMessage());
            return false;
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FENCED world={} reason=anchor_lease_invalid error={}",
                    settings.world(), failure.toString());
            return false;
        }
        try (WorldStoreClient client = new WorldStoreClient(settings.sidecarAddress(), settings.nodeId(),
                settings.timeout())) {
            return publishWithClient(client, lease.epoch(), marker, markerPath, localChecksum, payload, settings);
        }
    }

    private static boolean publishWithClient(WorldStoreClient client, long epoch, MarkerCheck marker,
                                             Path markerPath, String localChecksum, byte[] payload,
                                             Settings settings) {
        DataVersion resolvedBase = null;
        if (pending != null) {
            final PendingPublish current = pending;
            if (!current.world().equals(settings.world())) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_world_mismatch pendingWorld={}",
                        settings.world(), current.world());
                return false;
            }
            final Resolution resolution = resolvePending(client, settings, epoch, current);
            if (resolution.outcome() == ResolutionOutcome.UNCONFIRMED) {
                return false;
            }
            if (resolution.outcome() == ResolutionOutcome.CONFLICT) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_unresolved operation={}",
                        settings.world(), current.operationId());
                return false;
            }
            pending = null;
            resolvedBase = resolution.version();
            if (localChecksum.equals(resolvedBase.checksum())) {
                if (!writeMarkerSafe(markerPath, settings, resolvedBase, "publish")) {
                    return false;
                }
                LOGGER.info("LOOM_WORLD_DATA_PUBLISHED world={} version={} sequence={} checksum={} size={} epoch={} resolvedPending=true",
                        settings.world(), resolvedBase.version(), resolvedBase.sequence(), resolvedBase.checksum(),
                        payload.length, epoch);
                return true;
            }
        }

        final WorldStoreClient.WorldDataHead head;
        try {
            head = client.readWorldHead(settings.world(), epoch);
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=head_read_failed status={} error={}",
                    settings.world(), failure.getStatus().getCode(), failure.getMessage());
            return false;
        }
        final WorldStoreClient.WorldDataNameHead entry = entryForName(head, NAME);
        final DataVersion authority = entry == null ? null : fromHeadEntry(entry);
        if (resolvedBase != null && (authority == null || !authority.equals(resolvedBase))) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_base_not_current operationBaseVersion={} headVersion={}",
                    settings.world(), resolvedBase.version(), authority == null ? -1 : authority.version());
            return false;
        }
        if (authority != null && localChecksum.equals(authority.checksum())) {
            if (marker.state() == MarkerState.VALID && marker.version().version() > authority.version()) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=local_ahead localVersion={} remoteVersion={}",
                        settings.world(), marker.version().version(), authority.version());
                return false;
            }
            if (!writeMarkerSafe(markerPath, settings, authority, "publish")) {
                return false;
            }
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_SKIPPED world={} reason=already_current version={} sequence={} checksum={}",
                    settings.world(), authority.version(), authority.sequence(), authority.checksum());
            return true;
        }
        if (resolvedBase == null && authority != null
                && (marker.state() != MarkerState.VALID || !marker.version().equals(authority))) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=authority_mismatch localVersion={} remoteVersion={} localChecksum={} remoteChecksum={}",
                    settings.world(), marker.state() == MarkerState.VALID ? marker.version().version() : -1,
                    authority.version(), marker.state() == MarkerState.VALID ? marker.version().checksum() : "-",
                    authority.checksum());
            return false;
        }
        if (authority == null && marker.state() == MarkerState.VALID) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=remote_missing_local_applied localVersion={}",
                    settings.world(), marker.version().version());
            return false;
        }

        final long previousSequence = authority == null ? 0L : authority.sequence();
        final UUID operationId = UUID.randomUUID();
        pending = new PendingPublish(settings.world(), operationId, previousSequence, payload.clone(), localChecksum);
        final WorldStoreClient.WorldDataCommit commit;
        try {
            commit = client.commitWorldData(settings.world(), NAME, epoch, operationId, previousSequence, payload);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} checksum={} code={} error={}",
                        settings.world(), operationId, previousSequence, localChecksum, code, failure.getMessage());
                return false;
            }
            pending = null;
            if (code == Status.Code.ABORTED || code == Status.Code.ALREADY_EXISTS) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=version_conflict operation={} previousSequence={} code={} error={}",
                        settings.world(), operationId, previousSequence, code, failure.getMessage());
            } else if (code == Status.Code.FAILED_PRECONDITION || code == Status.Code.PERMISSION_DENIED) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FENCED world={} operation={} previousSequence={} code={} error={}",
                        settings.world(), operationId, previousSequence, code, failure.getMessage());
            } else {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=commit_rejected operation={} previousSequence={} code={} error={}",
                        settings.world(), operationId, previousSequence, code, failure.getMessage());
            }
            return false;
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} checksum={} reason=response_invalid error={}",
                    settings.world(), operationId, previousSequence, localChecksum, failure.toString());
            return false;
        }
        final DataVersion committed = fromCommit(commit);
        if (!localChecksum.equals(committed.checksum())
                || authority != null && committed.version() <= authority.version()
                || committed.sequence() != previousSequence + 1) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} reason=receipt_mismatch version={} sequence={} checksum={}",
                    settings.world(), operationId, previousSequence, committed.version(), committed.sequence(),
                    committed.checksum());
            return false;
        }
        pending = null;
        if (!writeMarkerSafe(markerPath, settings, committed, "publish")) {
            return false;
        }
        LOGGER.info("LOOM_WORLD_DATA_PUBLISHED world={} version={} sequence={} checksum={} size={} epoch={} previousSequence={}",
                settings.world(), committed.version(), committed.sequence(), committed.checksum(), payload.length,
                epoch, previousSequence);
        return true;
    }

    private static Resolution resolvePending(WorldStoreClient client, Settings settings, long epoch,
                                             PendingPublish current) {
        final WorldStoreClient.WorldDataSnapshot snapshot;
        try {
            snapshot = client.readWorldData(settings.world(), NAME, epoch);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                if (current.previousSequence() != 0L) {
                    LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_predecessor_missing operation={} previousSequence={}",
                            settings.world(), current.operationId(), current.previousSequence());
                    return Resolution.conflict();
                }
                return retryPendingCommit(client, settings, epoch, current);
            }
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} reason=pending_read_failed code={} error={}",
                        settings.world(), current.operationId(), current.previousSequence(), code,
                        failure.getMessage());
                return Resolution.unconfirmed();
            }
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} operation={} reason=pending_read_failed code={} error={}",
                    settings.world(), current.operationId(), code, failure.getMessage());
            return Resolution.conflict();
        }
        final WorldStoreClient.WorldDataCommit receipt = snapshot.receipt();
        final DataVersion version = fromCommit(receipt);
        if (receipt.operationId().equals(current.operationId())
                && current.checksum().equals(version.checksum())) {
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_RESOLVED world={} operation={} version={} sequence={}",
                    settings.world(), current.operationId(), version.version(), version.sequence());
            return Resolution.resolved(version);
        }
        LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_not_head operation={} currentVersion={} currentSequence={}",
                settings.world(), current.operationId(), receipt.version(), receipt.sequence());
        return Resolution.conflict();
    }

    private static Resolution retryPendingCommit(WorldStoreClient client, Settings settings, long epoch,
                                                 PendingPublish current) {
        final WorldStoreClient.WorldDataCommit commit;
        try {
            commit = client.commitWorldData(settings.world(), NAME, epoch, current.operationId(),
                    current.previousSequence(), current.payload());
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} reason=pending_retry_unconfirmed code={} error={}",
                        settings.world(), current.operationId(), current.previousSequence(), code,
                        failure.getMessage());
                return Resolution.unconfirmed();
            }
            pending = null;
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} reason=pending_retry_rejected operation={} previousSequence={} code={} error={}",
                    settings.world(), current.operationId(), current.previousSequence(), code, failure.getMessage());
            return Resolution.conflict();
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} reason=pending_retry_response_invalid error={}",
                    settings.world(), current.operationId(), current.previousSequence(), failure.toString());
            return Resolution.unconfirmed();
        }
        final DataVersion version = fromCommit(commit);
        if (!current.checksum().equals(version.checksum())
                || version.sequence() != current.previousSequence() + 1) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} operation={} previousSequence={} reason=pending_retry_receipt_mismatch version={} sequence={}",
                    settings.world(), current.operationId(), current.previousSequence(), version.version(),
                    version.sequence());
            return Resolution.unconfirmed();
        }
        LOGGER.info("LOOM_WORLD_DATA_PUBLISH_RESOLVED world={} operation={} version={} sequence={} retried=true",
                settings.world(), current.operationId(), version.version(), version.sequence());
        return Resolution.resolved(version);
    }

    private static void restoreLevelData(Path levelDataFile, Settings settings) throws IOException {
        final Path markerPath = markerPath(levelDataFile);
        final MarkerCheck marker = inspectMarker(markerPath, settings);
        if (marker.state() == MarkerState.INVALID) {
            throw failRestore(settings, marker, "local_marker_invalid", marker.reason());
        }
        final byte[] local = readLocalLevelData(levelDataFile);
        final String localChecksum = local == null ? null : sha256Hex(local);
        final RemoteData remote;
        try {
            remote = fetchRemote(settings);
        } catch (RemoteFailure failure) {
            if (failure.unavailable() && settings.restoreFallback()
                    && canUseLocalFallback(marker, local, localChecksum)) {
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_FALLBACK world={} reason=remote_unavailable detail={}",
                        settings.world(), failure.getMessage());
                return;
            }
            throw failRestore(settings, marker, failure.unavailable() ? "remote_unavailable" : "remote_rejected",
                    failure.getMessage());
        }
        if (remote.version() == null) {
            if (local == null && marker.state() == MarkerState.ABSENT) {
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={} reason=no_remote_fresh", settings.world());
                return;
            }
            if (settings.restoreFallback() && canUseLocalFallback(marker, local, localChecksum)) {
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_FALLBACK world={} reason=no_remote localVersion={}",
                        settings.world(), marker.state() == MarkerState.VALID ? marker.version().version() : -1);
                return;
            }
            throw failRestore(settings, marker, "remote_missing", "localPresent=" + (local != null));
        }
        final DataVersion remoteVersion = remote.version();
        if (marker.state() == MarkerState.ABSENT) {
            if (local == null) {
                applyRestored(levelDataFile, markerPath, settings, remoteVersion, remote.payload());
                LOGGER.info("LOOM_WORLD_DATA_RESTORED world={} version={} sequence={} checksum={} size={} epoch={} previousVersion=-1",
                        settings.world(), remoteVersion.version(), remoteVersion.sequence(), remoteVersion.checksum(),
                        remote.payload().length, remoteVersion.writtenEpoch());
                return;
            }
            if (localChecksum.equals(remoteVersion.checksum())) {
                writeMarker(markerPath, settings, remoteVersion);
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={} reason=marker_initialized version={} checksum={}",
                        settings.world(), remoteVersion.version(), remoteVersion.checksum());
                return;
            }
            throw failRestore(settings, marker, "local_untracked_conflict",
                    "localChecksum=" + localChecksum + " remoteChecksum=" + remoteVersion.checksum());
        }
        if (local == null) {
            throw failRestore(settings, marker, "local_missing", "markerVersion=" + marker.version().version());
        }
        final DataVersion applied = marker.version();
        if (!localChecksum.equals(applied.checksum())) {
            if (localChecksum.equals(remoteVersion.checksum()) && applied.version() <= remoteVersion.version()) {
                writeMarker(markerPath, settings, remoteVersion);
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_MARKER_RECOVERED world={} version={} checksum={}",
                        settings.world(), remoteVersion.version(), remoteVersion.checksum());
                return;
            }
            throw failRestore(settings, marker, "local_corrupt",
                    "localChecksum=" + localChecksum + " markerChecksum=" + applied.checksum());
        }
        if (applied.version() > remoteVersion.version()) {
            throw failRestore(settings, marker, "local_ahead",
                    "localVersion=" + applied.version() + " remoteVersion=" + remoteVersion.version());
        }
        if (applied.version() == remoteVersion.version()) {
            if (applied.equals(remoteVersion)) {
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={} reason=applied version={} sequence={} checksum={}",
                        settings.world(), applied.version(), applied.sequence(), applied.checksum());
                return;
            }
            throw failRestore(settings, marker, "remote_conflict",
                    "localVersion=" + applied.version() + " remoteVersion=" + remoteVersion.version());
        }
        if (applied.checksum().equals(remoteVersion.checksum())) {
            writeMarker(markerPath, settings, remoteVersion);
            LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={} reason=same_content version={} previousVersion={}",
                    settings.world(), remoteVersion.version(), applied.version());
            return;
        }
        applyRestored(levelDataFile, markerPath, settings, remoteVersion, remote.payload());
        LOGGER.info("LOOM_WORLD_DATA_RESTORED world={} version={} sequence={} checksum={} size={} epoch={} previousVersion={}",
                settings.world(), remoteVersion.version(), remoteVersion.sequence(), remoteVersion.checksum(),
                remote.payload().length, remoteVersion.writtenEpoch(), applied.version());
    }

    private static void applyRestored(Path levelDataFile, Path markerPath, Settings settings,
                                      DataVersion version, byte[] payload) throws IOException {
        replaceLevelDataAtomically(levelDataFile, payload);
        writeMarker(markerPath, settings, version);
    }

    private static RemoteData fetchRemote(Settings settings) {
        final Lease lease;
        try {
            lease = leaseKeeper(settings).ensureFresh();
        } catch (StatusRuntimeException failure) {
            throw classifyRemote("lease.acquire", failure);
        } catch (RuntimeException failure) {
            throw new RemoteFailure(false, "lease.acquire failed: " + failure.getMessage());
        }
        final long epoch = lease.epoch();
        try (WorldStoreClient journal = new WorldStoreClient(settings.sidecarAddress(), settings.nodeId(),
                settings.timeout())) {
            final WorldStoreClient.WorldDataHead head;
            try {
                head = journal.readWorldHead(settings.world(), epoch);
            } catch (StatusRuntimeException failure) {
                throw classifyRemote("worldhead.read", failure);
            }
            final WorldStoreClient.WorldDataNameHead entry = entryForName(head, NAME);
            if (entry == null) {
                return new RemoteData(null, null);
            }
            final WorldStoreClient.WorldDataSnapshot snapshot;
            try {
                snapshot = journal.readWorldData(settings.world(), NAME, epoch);
            } catch (StatusRuntimeException failure) {
                throw classifyRemote("worlddata.read", failure);
            }
            final DataVersion receipt = fromCommit(snapshot.receipt());
            if (!receipt.equals(fromHeadEntry(entry))) {
                throw new RemoteFailure(false, "world-data head and read receipt disagree for level.dat");
            }
            return new RemoteData(receipt, snapshot.payload());
        }
    }

    private static LoomWorldDataLeaseKeeper leaseKeeper(Settings settings) {
        final String key = settings.sidecarAddress() + "\u0000" + settings.nodeId() + "\u0000" + settings.world()
                + "\u0000" + settings.leaseDuration() + "\u0000" + settings.renewalInterval() + "\u0000"
                + settings.renewalMargin() + "\u0000" + settings.timeout();
        synchronized (LEASE_LOCK) {
            if (shuttingDown) {
                throw new IllegalStateException("Loom WorldData is shut down");
            }
            LoomWorldDataLeaseKeeper keeper = LEASE_KEEPERS.get(key);
            if (keeper == null) {
                keeper = new LoomWorldDataLeaseKeeper(settings, Clock.systemUTC(), true);
                LEASE_KEEPERS.put(key, keeper);
            }
            return keeper;
        }
    }

    private static RemoteFailure classifyRemote(String operation, StatusRuntimeException failure) {
        final Status.Code code = failure.getStatus().getCode();
        final boolean unavailable = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.UNKNOWN || code == Status.Code.CANCELLED;
        return new RemoteFailure(unavailable, operation + " failed: " + code + " " + failure.getMessage(), failure);
    }

    private static boolean canUseLocalFallback(MarkerCheck marker, byte[] local, String localChecksum) {
        if (local == null || marker.state() == MarkerState.INVALID) {
            return false;
        }
        return marker.state() == MarkerState.ABSENT || localChecksum.equals(marker.version().checksum());
    }

    private static IllegalStateException failRestore(Settings settings, MarkerCheck marker, String reason,
                                                     String detail) {
        final long localVersion = marker != null && marker.state() == MarkerState.VALID
                ? marker.version().version() : -1L;
        LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} reason={} localMarker={} localVersion={} detail={}",
                settings.world(), NAME, reason, marker == null ? "unknown" : marker.state(), localVersion, detail);
        return new IllegalStateException("Loom WorldData restore failed: " + reason + " (" + detail + ")");
    }

    static Path markerPath(Path levelDataFile) {
        return levelDataFile.resolveSibling(MARKER_NAME);
    }

    static MarkerCheck inspectMarker(Path markerPath, Settings settings) {
        if (!Files.exists(markerPath, LinkOption.NOFOLLOW_LINKS)) {
            return new MarkerCheck(MarkerState.ABSENT, null, "marker_missing");
        }
        if (!Files.isRegularFile(markerPath, LinkOption.NOFOLLOW_LINKS)) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_not_regular");
        }
        final Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(markerPath, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException | RuntimeException failure) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_unreadable");
        }
        if (!Integer.toString(FORMAT).equals(properties.getProperty("format"))
                || !settings.world().equals(properties.getProperty("world"))
                || !NAME.equals(properties.getProperty("name"))) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_identity_invalid");
        }
        final long version;
        final long sequence;
        final long writtenEpoch;
        try {
            version = Long.parseLong(properties.getProperty("version", "0"));
            sequence = Long.parseLong(properties.getProperty("sequence", "0"));
            writtenEpoch = Long.parseLong(properties.getProperty("writtenEpoch", "0"));
        } catch (NumberFormatException failure) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_numbers_invalid");
        }
        final String checksum = properties.getProperty("checksum", "");
        final String writer = properties.getProperty("writerNodeId", "");
        if (version <= 0L || sequence <= 0L || writtenEpoch <= 0L
                || !CHECKSUM.matcher(checksum).matches() || !NODE_ID.matcher(writer).matches()) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_fields_invalid");
        }
        return new MarkerCheck(MarkerState.VALID,
                new DataVersion(version, sequence, checksum, writtenEpoch, writer), "ok");
    }

    static void writeMarker(Path markerPath, Settings settings, DataVersion version) throws IOException {
        final String text = "format=" + FORMAT + "\n"
                + "world=" + settings.world() + "\n"
                + "name=" + NAME + "\n"
                + "version=" + version.version() + "\n"
                + "sequence=" + version.sequence() + "\n"
                + "checksum=" + version.checksum() + "\n"
                + "writtenEpoch=" + version.writtenEpoch() + "\n"
                + "writerNodeId=" + version.writerNodeId() + "\n";
        writeBytesAtomically(markerPath, text.getBytes(StandardCharsets.UTF_8));
    }

    private static boolean writeMarkerSafe(Path markerPath, Settings settings, DataVersion version, String stage) {
        try {
            writeMarker(markerPath, settings, version);
            return true;
        } catch (IOException failure) {
            LOGGER.error("LOOM_WORLD_DATA_MARKER_WRITE_FAILED world={} stage={} version={} error={}",
                    settings.world(), stage, version.version(), failure.toString());
            return false;
        }
    }

    private static void replaceLevelDataAtomically(Path levelDataFile, byte[] payload) throws IOException {
        final Path absolute = levelDataFile.toAbsolutePath().normalize();
        final Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("level.dat has no parent directory: " + absolute);
        }
        Files.createDirectories(parent);
        final Path oldFile = absolute.resolveSibling(absolute.getFileName().toString() + "_old");
        Path temporaryNew = writeTempForced(parent, ".level.dat-loom-new-", payload);
        Path temporaryOld = null;
        try {
            if (Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isRegularFile(absolute, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("level.dat is not a regular file: " + absolute);
                }
                temporaryOld = Files.createTempFile(parent, ".level.dat-loom-old-", ".tmp");
                Files.copy(absolute, temporaryOld, StandardCopyOption.REPLACE_EXISTING);
                forceFile(temporaryOld);
                Files.move(temporaryOld, oldFile, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                temporaryOld = null;
                forceDirectory(parent);
            }
            Files.move(temporaryNew, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            temporaryNew = null;
            forceDirectory(parent);
        } finally {
            if (temporaryNew != null) {
                Files.deleteIfExists(temporaryNew);
            }
            if (temporaryOld != null) {
                Files.deleteIfExists(temporaryOld);
            }
        }
    }

    private static Path writeTempForced(Path parent, String prefix, byte[] data) throws IOException {
        final Path temp = Files.createTempFile(parent, prefix, ".tmp");
        boolean complete = false;
        try {
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                final ByteBuffer buffer = ByteBuffer.wrap(data);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            complete = true;
            return temp;
        } finally {
            if (!complete) {
                Files.deleteIfExists(temp);
            }
        }
    }

    private static void writeBytesAtomically(Path target, byte[] data) throws IOException {
        final Path absolute = target.toAbsolutePath().normalize();
        final Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("file has no parent directory: " + absolute);
        }
        Files.createDirectories(parent);
        Path temporary = writeTempForced(parent, "." + absolute.getFileName() + "-", data);
        boolean moved = false;
        try {
            try {
                Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException failure) {
                Files.move(temporary, absolute, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;
            forceDirectory(parent);
        } finally {
            if (!moved) {
                Files.deleteIfExists(temporary);
            }
        }
    }

    private static void forceFile(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException failure) {
            // Directory fsync is best effort on filesystems that do not expose it.
        }
    }

    private static byte[] readLocalLevelData(Path levelDataFile) throws IOException {
        if (!Files.exists(levelDataFile, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        if (!Files.isRegularFile(levelDataFile, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("level.dat is not a regular file");
        }
        final long size = Files.size(levelDataFile);
        if (size <= 0L || size > MAX_PAYLOAD_BYTES) {
            throw new IOException("invalid local level.dat size " + size);
        }
        return Files.readAllBytes(levelDataFile);
    }

    private static byte[] readLevelDataFile(Path levelDataFile) throws IOException {
        if (!Files.isRegularFile(levelDataFile, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("level.dat is missing or not a regular file");
        }
        final long size = Files.size(levelDataFile);
        if (size <= 0L || size > MAX_PAYLOAD_BYTES) {
            throw new IOException("invalid level.dat size " + size);
        }
        return Files.readAllBytes(levelDataFile);
    }

    private static WorldStoreClient.WorldDataNameHead entryForName(WorldStoreClient.WorldDataHead head,
                                                                  String name) {
        for (WorldStoreClient.WorldDataNameHead entry : head.entries()) {
            if (name.equals(entry.name())) {
                return entry;
            }
        }
        return null;
    }

    private static DataVersion fromCommit(WorldStoreClient.WorldDataCommit commit) {
        return new DataVersion(commit.version(), commit.sequence(), HexFormat.of().formatHex(commit.checksum()),
                commit.writtenEpoch(), commit.writerNodeId());
    }

    private static DataVersion fromHeadEntry(WorldStoreClient.WorldDataNameHead entry) {
        return new DataVersion(entry.version(), entry.sequence(), HexFormat.of().formatHex(entry.checksum()),
                entry.writtenEpoch(), entry.writerNodeId());
    }

    static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static boolean isUnconfirmed(Status.Code code) {
        return code == Status.Code.DEADLINE_EXCEEDED || code == Status.Code.UNAVAILABLE
                || code == Status.Code.UNKNOWN || code == Status.Code.CANCELLED
                || code == Status.Code.INTERNAL || code == Status.Code.RESOURCE_EXHAUSTED;
    }

    /** Stops the WorldData anchor keepers and drops any queued asynchronous captures at exit. */
    public static void shutdown() {
        synchronized (QUEUE_LOCK) {
            if (shuttingDown) {
                return;
            }
            shuttingDown = true;
            for (PendingCapture capture : PENDING_CAPTURES.values()) {
                capture.completion.complete(false);
            }
            PENDING_CAPTURES.clear();
            pendingPublishBytes = 0L;
        }
        synchronized (LEASE_LOCK) {
            for (LoomWorldDataLeaseKeeper keeper : LEASE_KEEPERS.values()) {
                keeper.close();
            }
            LEASE_KEEPERS.clear();
        }
        LOGGER.info("LOOM_WORLD_DATA_SHUTDOWN queuedDropped=true coalesced={} rejected={}",
                coalescedPublishes, rejectedPublishes);
    }

    static void resetForTests() {
        awaitPublishQueueIdleForTests(5000L);
        publishDrainGate = null;
        synchronized (PUBLISH_LOCK) {
            pending = null;
        }
        synchronized (QUEUE_LOCK) {
            for (PendingCapture capture : PENDING_CAPTURES.values()) {
                capture.completion.complete(false);
            }
            PENDING_CAPTURES.clear();
            pendingPublishBytes = 0L;
            coalescedPublishes = 0L;
            rejectedPublishes = 0L;
            maxQueuedPublishes = 0;
            publishWorkerScheduled = false;
            shuttingDown = false;
        }
        synchronized (LEASE_LOCK) {
            for (LoomWorldDataLeaseKeeper keeper : LEASE_KEEPERS.values()) {
                keeper.close();
            }
            LEASE_KEEPERS.clear();
        }
    }

    enum MarkerState {
        ABSENT,
        VALID,
        INVALID
    }

    record MarkerCheck(MarkerState state, DataVersion version, String reason) {
    }

    record DataVersion(long version, long sequence, String checksum, long writtenEpoch, String writerNodeId) {
        DataVersion {
            Objects.requireNonNull(checksum, "checksum");
            Objects.requireNonNull(writerNodeId, "writerNodeId");
        }
    }

    record PendingPublish(String world, UUID operationId, long previousSequence, byte[] payload, String checksum) {
        PendingPublish {
            Objects.requireNonNull(world, "world");
            Objects.requireNonNull(operationId, "operationId");
            payload = Objects.requireNonNull(payload, "payload").clone();
            Objects.requireNonNull(checksum, "checksum");
        }

        @Override
        public byte[] payload() {
            return this.payload.clone();
        }
    }

    private record PendingCapture(String key, Path levelDataFile, byte[] payload, Settings settings,
                                  CompletableFuture<Boolean> completion) {
    }

    enum ResolutionOutcome {
        RESOLVED,
        UNCONFIRMED,
        CONFLICT
    }

    record Resolution(ResolutionOutcome outcome, DataVersion version) {
        static Resolution resolved(DataVersion version) {
            return new Resolution(ResolutionOutcome.RESOLVED, version);
        }

        static Resolution unconfirmed() {
            return new Resolution(ResolutionOutcome.UNCONFIRMED, null);
        }

        static Resolution conflict() {
            return new Resolution(ResolutionOutcome.CONFLICT, null);
        }
    }

    record RemoteData(DataVersion version, byte[] payload) {
        RemoteData {
            payload = payload == null ? null : payload.clone();
        }

        @Override
        public byte[] payload() {
            return this.payload == null ? null : this.payload.clone();
        }
    }

    private static final class RemoteFailure extends RuntimeException {
        private final boolean unavailable;

        RemoteFailure(boolean unavailable, String message) {
            super(message);
            this.unavailable = unavailable;
        }

        RemoteFailure(boolean unavailable, String message, Throwable cause) {
            super(message, cause);
            this.unavailable = unavailable;
        }

        boolean unavailable() {
            return this.unavailable;
        }
    }

    record Settings(String sidecarAddress, String nodeId, String world, Duration leaseDuration, Duration timeout,
                    boolean restoreFallback, Duration renewalInterval, Duration renewalMargin,
                    int maxPendingPublishes, int maxPendingBytes) {
        Settings {
            if (sidecarAddress == null || sidecarAddress.isBlank()) {
                throw new IllegalArgumentException("loom.sidecar-address is required for world data");
            }
            if (nodeId == null || nodeId.isBlank()) {
                throw new IllegalArgumentException("loom.node-id is required for world data");
            }
            if (world == null) {
                throw new IllegalArgumentException("loom.world-data-world is required for world data");
            }
            new RegionId(world, 0, 0);
            if (leaseDuration == null || leaseDuration.compareTo(Duration.ofSeconds(1)) < 0
                    || leaseDuration.compareTo(Duration.ofMinutes(5)) > 0) {
                throw new IllegalArgumentException("loom.lease-duration-millis must be 1000..300000 for world data");
            }
            if (timeout == null || timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException("loom.rpc-timeout-millis must be positive for world data");
            }
            if (renewalInterval == null || renewalInterval.isZero() || renewalInterval.isNegative()) {
                throw new IllegalArgumentException("loom.renewal-interval-millis must be positive for world data");
            }
            if (renewalMargin == null || renewalMargin.isZero() || renewalMargin.isNegative()) {
                throw new IllegalArgumentException("loom.renewal-margin-millis must be positive for world data");
            }
            if (renewalMargin.compareTo(leaseDuration) > 0) {
                throw new IllegalArgumentException("loom.renewal-margin-millis must not exceed loom.lease-duration-millis for world data");
            }
            if (renewalInterval.compareTo(renewalMargin) > 0) {
                throw new IllegalArgumentException("loom.renewal-interval-millis must not exceed loom.renewal-margin-millis for world data");
            }
            if (renewalInterval.compareTo(leaseDuration) >= 0) {
                throw new IllegalArgumentException("loom.renewal-interval-millis must be less than loom.lease-duration-millis for world data");
            }
            if (maxPendingPublishes < 1 || maxPendingBytes < 1) {
                throw new IllegalArgumentException("WorldData pending publish limits must be positive");
            }
        }

        Settings(String sidecarAddress, String nodeId, String world, Duration leaseDuration, Duration timeout,
                 boolean restoreFallback) {
            this(sidecarAddress, nodeId, world, leaseDuration, timeout, restoreFallback,
                    Duration.ofMillis(2000), Duration.ofMillis(2000), 16, 64 * 1024 * 1024);
        }

        static Settings from(ShreddedPaperConfiguration.Loom config) {
            return new Settings(config.sidecarAddress, config.nodeId, config.worldDataWorld,
                    Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis),
                    config.worldDataRestoreFallbackEnabled, Duration.ofMillis(config.renewalIntervalMillis),
                    Duration.ofMillis(config.renewalMarginMillis), config.worldDataMaxPendingPublishes,
                    config.worldDataMaxPendingBytes);
        }
    }
}
