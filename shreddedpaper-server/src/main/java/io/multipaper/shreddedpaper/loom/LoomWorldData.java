package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.server.MinecraftServer;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.LevelStorageSource;
import net.minecraft.world.level.storage.SavedDataStorage;
import org.slf4j.Logger;

import java.io.ByteArrayInputStream;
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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Loom WorldData integration for global {@code level.dat} and allowlisted SavedData files.
 *
 * <p>Publishing runs after the normal save boundary has successfully written the exact local
 * bytes; restoring runs before the target file is first read. Every managed file is an independent
 * {@code (world,name)} WorldData entry with its own marker, pending operation and version. There
 * is no cross-file transaction in the Loom WorldData protocol: a crash can leave some files from a
 * newer save cycle and others from an older one (per-file RPO). Deletes and renames are not
 * replicated. Immutable level.dat behavior and marker format are preserved; SavedData is opt-in
 * through {@code loom.world-data-saveddata-enabled}.</p>
 */
public final class LoomWorldData {
    static final String NAME = "level.dat";
    static final String MARKER_NAME = ".loom-world-data-level.properties";
    static final int FORMAT = 1;
    static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
    /** Hard cap for one server-thread SavedData flush batch await; late futures stay in the publisher. */
    private static final long MAX_SAVED_DATA_FLUSH_AWAIT_MILLIS = 5000L;
    static final String SAVED_DATA_PREFIX = "data/";
    static final String DIMENSION_SAVED_DATA_PREFIX = "dimensions/";

    /** SavedData ids in the global world data directory (data/minecraft/*.dat). */
    static final Set<String> DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST = Set.of(
            "minecraft:world_clocks",
            "minecraft:custom_boss_events",
            "minecraft:random_sequences",
            "minecraft:scoreboard",
            "minecraft:stopwatches");

    /** SavedData ids inside each dimension world data directory (dimensions/<ns>/<path>/data/minecraft/*.dat). */
    static final Set<String> DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST = Set.of(
            "minecraft:chunk_tickets",
            "minecraft:ender_dragon_fight",
            "minecraft:game_rules",
            "minecraft:raids",
            "minecraft:scheduled_events",
            "minecraft:wandering_trader",
            "minecraft:weather",
            "minecraft:world_clocks",
            "minecraft:world_border",
            "minecraft:world_gen_settings",
            "paper:level_overrides",
            "paper:metadata");

    private static final Pattern CHECKSUM = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
    private static final Pattern SAVED_DATA_ID = Pattern.compile("[a-z0-9_.-]+:[a-z0-9_./-]+");
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final int MIN_PUBLISH_THREADS = 1;
    private static final int MAX_PUBLISH_THREADS = 16;
    private static final int DEFAULT_PUBLISH_THREADS = 4;
    private static final Object PUBLISHER_LOCK = new Object();
    private static final Object QUEUE_LOCK = new Object();
    private static final Object LEASE_LOCK = new Object();
    private static final AtomicInteger PUBLISHER_THREAD_IDS = new AtomicInteger();
    private static final ThreadPoolExecutor PUBLISHER = new ThreadPoolExecutor(
            DEFAULT_PUBLISH_THREADS, DEFAULT_PUBLISH_THREADS, 60L, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(), runnable -> {
                Thread thread = new Thread(runnable,
                        "LoomWorldData-publisher-" + PUBLISHER_THREAD_IDS.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            });
    private static volatile int configuredPublishThreads = DEFAULT_PUBLISH_THREADS;
    private static final Map<String, PendingCapture> PENDING_CAPTURES = new LinkedHashMap<>();
    private static final Set<String> IN_FLIGHT_KEYS = new HashSet<>();
    private static final Map<String, Object> PUBLISH_LOCKS = new ConcurrentHashMap<>();
    private static final Map<String, LoomWorldDataLeaseKeeper> LEASE_KEEPERS = new HashMap<>();
    private static final Map<String, PendingPublish> PENDING_PUBLISHES = new ConcurrentHashMap<>();
    private static int activePublishWorkers;
    private static int inFlightPublishes;
    private static int inFlightFlushPublishes;
    private static int queuedFlushPublishes;
    private static long pendingPublishBytes;
    private static long coalescedPublishes;
    private static long rejectedPublishes;
    private static int maxQueuedPublishes;
    private static volatile CountDownLatch publishDrainGate;
    private static volatile boolean shuttingDown;
    private static final ThreadLocal<Boolean> LAST_PUBLISH_NEW_COMMIT = ThreadLocal.withInitial(() -> false);

    @FunctionalInterface
    interface PayloadValidator {
        void validate(byte[] payload) throws IOException;
    }

    private static final PayloadValidator NO_VALIDATION = payload -> {
    };

    /**
     * SavedData files are gzip-compressed NBT compounds carrying a {@code data} compound. The
     * payload is validated before it can replace a local file or be committed.
     */
    private static final PayloadValidator SAVED_DATA_VALIDATOR = payload -> {
        final CompoundTag tag;
        try (ByteArrayInputStream input = new ByteArrayInputStream(payload)) {
            tag = NbtIo.readCompressed(input, NbtAccounter.create(128L * 1024L * 1024L));
        } catch (IOException | RuntimeException failure) {
            throw new IOException("invalid compressed NBT: " + failure.getMessage(), failure);
        }
        if (tag == null || !(tag.get("data") instanceof CompoundTag)) {
            throw new IOException("SavedData root is missing the data compound");
        }
    };

    private LoomWorldData() {
    }

    /**
     * Runs in {@code Main} after the level access/lock exists but before {@code level.dat} is
     * first read (which is before DedicatedServer.loadLevel).
     */
    public static void restoreBeforeWorldLoad(LevelStorageSource.LevelStorageAccess access,
                                             ShreddedPaperConfiguration.Loom config) {
        if (config == null) {
            return;
        }
        LoomGlobalWorldDataReadinessServer.startIfEnabled(config, access.getLevelPath(LevelResource.ROOT));
        LoomGlobalWorldDataReadiness.markStartupRestoring();
        if (config.standbyEnabled) {
            // t21 Option A standby gate: pause before any WorldData/SavedData restore, level data
            // read, MinecraftServer construction, level load, WorldStore restore or authority RPC.
            try {
                LoomStandbyGate.awaitActivation(config, access.getLevelPath(LevelResource.ROOT));
            } catch (RuntimeException failure) {
                LoomStandbyGate.markFailed();
                LoomGlobalWorldDataReadiness.markStartupFailed(failure.toString());
                LOGGER.error("LOOM_STANDBY_ACTIVATION_FAILED node={} stage=activation_gate error={}",
                        config.nodeId, failure.toString());
                throw failure;
            }
        }
        if (!config.worldDataEnabled) {
            LoomGlobalWorldDataReadiness.markStartupReady();
            return;
        }
        try {
            restoreBeforeWorldLoad(access.getLevelPath(LevelResource.LEVEL_DATA_FILE), config);
            // ShreddedPaper start - the overworld dimension's allowlisted SavedData (notably
            // world_gen_settings.dat) is read by Main/LevelStorageSource while loading level data,
            // before PaperWorldLoader's per-dimension restore hook runs. Restore the overworld
            // dimension files here as well; the later per-dimension restore is idempotent.
            if (activeSavedData(config)) {
                restoreOverworldSavedDataForStartup(access.getLevelPath(LevelResource.ROOT), config);
            }
            // ShreddedPaper end
            LoomGlobalWorldDataReadiness.markStartupReady();
        } catch (IOException failure) {
            LoomGlobalWorldDataReadiness.markStartupFailed(failure.toString());
            if (config.standbyEnabled) {
                LoomStandbyGate.markFailed();
                LOGGER.error("LOOM_STANDBY_ACTIVATION_FAILED node={} stage=main_restore error={}",
                        config.nodeId, failure.toString());
            }
            throw new UncheckedIOException("Loom WorldData restore failed; refusing to read level.dat", failure);
        } catch (RuntimeException failure) {
            LoomGlobalWorldDataReadiness.markStartupFailed(failure.toString());
            if (config.standbyEnabled) {
                LoomStandbyGate.markFailed();
                LOGGER.error("LOOM_STANDBY_ACTIVATION_FAILED node={} stage=main_restore error={}",
                        config.nodeId, failure.toString());
            }
            throw failure;
        }
    }

    /**
     * Restores the overworld dimension's allowlisted SavedData before Main reads level data.
     * {@code LevelStorageSource.getLevelDataAndDimensions} reads the overworld
     * {@code world_gen_settings.dat} while loading {@code level.dat}, which is before
     * {@code PaperWorldLoader}'s per-dimension restore hook runs; the later hook is idempotent.
     */
    static void restoreOverworldSavedDataForStartup(Path worldRoot, ShreddedPaperConfiguration.Loom config) {
        restoreDimensionSavedData(worldRoot, "minecraft:overworld", config);
    }

    /** Package-visible path entry point used by the Main hook and focused tests. */
    static void restoreBeforeWorldLoad(Path levelDataFile, ShreddedPaperConfiguration.Loom config) throws IOException {
        if (config == null || !config.worldDataEnabled) {
            return;
        }
        final Settings settings = settingsForStartup(config, (config.worldDataWorld == null ? "?" : config.worldDataWorld));
        try {
            restore(levelTarget(levelDataFile, settings), settings);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    settings.world(), NAME, failure.toString(), failure);
            throw failure;
        }
    }

    /**
     * Restores allowlisted global SavedData files before {@code MinecraftServer} constructs its
     * global {@code SavedDataStorage} and reads any saved data. Any enabled failure refuses
     * startup; SavedData never uses marker-ABSENT fallback.
     */
    public static void restoreGlobalSavedData(Path worldRoot, ShreddedPaperConfiguration.Loom config) {
        if (!activeSavedData(config)) {
            return;
        }
        final Settings base = settingsForStartup(config, config.worldDataWorld);
        final Settings settings = base.withWorld(base.world());
        final Path root = worldRoot.toAbsolutePath().normalize();
        try {
            final List<String> ids = sorted(settings.savedDataGlobalAllowlist());
            for (String id : ids) {
                final String relative = globalSavedDataRelativePath(id);
                final Path file = resolveUnderRoot(root, relative);
                restore(new Target(settings.world(), relative, file, false, false, SAVED_DATA_VALIDATOR),
                        settings);
            }
            if (!ids.isEmpty()) {
                LOGGER.info("LOOM_WORLD_DATA_SAVED_RESTORE_COMPLETE world={} scope=global files={}",
                        settings.world(), ids.size());
            }
        } catch (IOException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    settings.world(), "saveddata-global", failure.toString(), failure);
            throw new UncheckedIOException("Loom WorldData SavedData restore failed for global files", failure);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    settings.world(), "saveddata-global", failure.toString(), failure);
            throw failure;
        }
    }

    /**
     * Restores allowlisted SavedData files for one dimension before Paper reads/migrates that
     * dimension. The dimension identifier is the WorldData world key and its anchor is
     * {@code (dimensionId,0,0)}.
     */
    public static void restoreDimensionSavedData(Path worldRoot, String dimensionId,
                                                 ShreddedPaperConfiguration.Loom config) {
        if (!activeSavedData(config)) {
            return;
        }
        final Settings base = settingsForStartup(config, config.worldDataWorld);
        if (dimensionId == null || !SAVED_DATA_ID.matcher(dimensionId).matches()) {
            final IllegalStateException failure = new IllegalStateException(
                    "Unsupported dimension identifier for Loom WorldData SavedData: " + dimensionId);
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} reason=unsupported_dimension error={}",
                    dimensionId, "saveddata-dimension", failure.toString());
            throw failure;
        }
        final Settings settings;
        try {
            settings = base.withWorld(dimensionId);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} reason=unsupported_dimension error={}",
                    dimensionId, "saveddata-dimension", failure.toString());
            throw new IllegalStateException("Unsupported dimension identifier for Loom WorldData SavedData: "
                    + dimensionId + " (" + failure.getMessage() + ")", failure);
        }
        final Path root = worldRoot.toAbsolutePath().normalize();
        try {
            final List<String> ids = sorted(settings.savedDataDimensionAllowlist());
            for (String id : ids) {
                final String relative = dimensionSavedDataRelativePath(dimensionId, id);
                final Path file = resolveUnderRoot(root, relative);
                restore(new Target(dimensionId, relative, file, false, false, SAVED_DATA_VALIDATOR),
                        settings);
            }
            if (!ids.isEmpty()) {
                LOGGER.info("LOOM_WORLD_DATA_SAVED_RESTORE_COMPLETE world={} scope=dimension files={}",
                        dimensionId, ids.size());
            }
        } catch (IOException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    dimensionId, "saveddata-dimension", failure.toString(), failure);
            throw new UncheckedIOException("Loom WorldData SavedData restore failed for dimension " + dimensionId,
                    failure);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} error={}",
                    dimensionId, "saveddata-dimension", failure.toString(), failure);
            throw failure;
        }
    }

    /** Attaches the global SavedDataStorage to the WorldData publisher. Disabled is a no-op. */
    public static void attachGlobalSavedData(SavedDataStorage storage, Path worldRoot,
                                             ShreddedPaperConfiguration.Loom config) {
        if (storage == null || !activeSavedData(config)) {
            return;
        }
        final Settings settings = settingsForStartup(config, config.worldDataWorld);
        storage.loomAttachWorldData(new SavedDataContext(worldRoot.toAbsolutePath().normalize(),
                settings.world(), false, settings.withWorld(settings.world())));
    }

    /** Attaches a per-dimension SavedDataStorage to the WorldData publisher. Disabled is a no-op. */
    public static void attachDimensionSavedData(SavedDataStorage storage, String dimensionId, Path worldRoot,
                                                ShreddedPaperConfiguration.Loom config) {
        if (storage == null || !activeSavedData(config)) {
            return;
        }
        final Settings base = settingsForStartup(config, config.worldDataWorld);
        final Settings settings;
        try {
            settings = base.withWorld(dimensionId);
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Unsupported dimension identifier for Loom WorldData SavedData: "
                    + dimensionId + " (" + failure.getMessage() + ")", failure);
        }
        storage.loomAttachWorldData(new SavedDataContext(worldRoot.toAbsolutePath().normalize(),
                dimensionId, true, settings));
    }

    /**
     * Called by the patched SavedDataStorage after a file was atomically written. Non-allowlisted
     * files return {@code true} without network activity. When the integration is disabled this is
     * a no-op.
     */
    public static boolean afterSavedDataWrite(SavedDataContext context, Path localFile, String savedDataId,
                                              byte[] payload, boolean flush) {
        if (context == null || !context.settings.savedDataEnabled()) {
            return true;
        }
        final Settings settings = context.settings;
        final SavedDataWritePlan plan = planSavedDataWrite(context, localFile, savedDataId);
        if (plan.disposition() == SavedDataWriteDisposition.NOT_MANAGED) {
            return true;
        }
        if (plan.disposition() == SavedDataWriteDisposition.REJECTED) {
            return false;
        }
        return publishOrWait(plan.target(), payload, settings, flush);
    }

    /**
     * Returns a future completed with the real publication result for one SavedData write. The
     * patched SavedDataStorage uses this for asynchronous (flush=false) saves so that a later
     * publication failure can re-mark the data dirty and be observed by {@code saveAndJoin()}.
     * Non-managed files and disabled integrations complete immediately with true; validation or
     * path rejections complete immediately with false.
     */
    public static CompletableFuture<Boolean> submitSavedDataWrite(SavedDataContext context, Path localFile,
                                                                  String savedDataId, byte[] payload,
                                                                  boolean flush) {
        if (context == null || !context.settings.savedDataEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        final Settings settings = context.settings;
        final SavedDataWritePlan plan = planSavedDataWrite(context, localFile, savedDataId);
        if (plan.disposition() == SavedDataWriteDisposition.NOT_MANAGED) {
            return CompletableFuture.completedFuture(true);
        }
        if (plan.disposition() == SavedDataWriteDisposition.REJECTED) {
            return CompletableFuture.completedFuture(false);
        }
        final Target target = plan.target();
        final Settings worldSettings = settings.withWorld(target.world());
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_size size={}",
                    target.world(), logName(target), payload == null ? -1 : payload.length);
            return CompletableFuture.completedFuture(false);
        }
        try {
            target.validator().validate(payload);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_invalid error={}",
                    target.world(), logName(target), failure.toString());
            return CompletableFuture.completedFuture(false);
        }
        final PendingCapture capture = enqueueCapture(target, payload, worldSettings, flush);
        return capture == null ? CompletableFuture.completedFuture(false) : capture.completion;
    }

    private enum SavedDataWriteDisposition {
        NOT_MANAGED,
        REJECTED,
        TARGET
    }

    private record SavedDataWritePlan(SavedDataWriteDisposition disposition, Target target) {
    }

    private static SavedDataWritePlan planSavedDataWrite(SavedDataContext context, Path localFile,
                                                         String savedDataId) {
        final Settings settings = context.settings;
        final Set<String> allowlist = context.dimensionStorage
                ? settings.savedDataDimensionAllowlist() : settings.savedDataGlobalAllowlist();
        if (!allowlist.contains(savedDataId)) {
            return new SavedDataWritePlan(SavedDataWriteDisposition.NOT_MANAGED, null);
        }
        final Path root = context.worldRoot;
        final Path absolute = localFile.toAbsolutePath().normalize();
        if (!absolute.startsWith(root)) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} name={} reason=path_outside_world error=file={}",
                    context.worldKey, savedDataId, absolute);
            return new SavedDataWritePlan(SavedDataWriteDisposition.REJECTED, null);
        }
        final String relative = toPosixRelative(root.relativize(absolute));
        final String expected;
        try {
            expected = context.dimensionStorage
                    ? dimensionSavedDataRelativePath(context.worldKey, savedDataId)
                    : globalSavedDataRelativePath(savedDataId);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} name={} reason=invalid_allowlist error={}",
                    context.worldKey, savedDataId, failure.toString());
            return new SavedDataWritePlan(SavedDataWriteDisposition.REJECTED, null);
        }
        if (!relative.equals(expected)) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} name={} reason=path_mismatch expected={} actual={}",
                    context.worldKey, savedDataId, expected, relative);
            return new SavedDataWritePlan(SavedDataWriteDisposition.REJECTED, null);
        }
        final Target target = new Target(context.worldKey, relative, absolute, false, false, SAVED_DATA_VALIDATOR);
        return new SavedDataWritePlan(SavedDataWriteDisposition.TARGET, target);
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
        final Settings settings = settingsForSave(config);
        if (settings == null) {
            return false;
        }
        final Path levelDataFile = server.getWorldPath(LevelResource.LEVEL_DATA_FILE);
        return afterSaveAll(levelDataFile, settings, flush);
    }

    /**
     * Hook for the autosave path in {@code MinecraftServer.saveGlobalData(false)} which does not go
     * through {@code DedicatedServer.saveAllChunks}. Only publish when the level.dat write
     * succeeded.
     */
    public static boolean afterGlobalSave(MinecraftServer server, ShreddedPaperConfiguration.Loom config,
                                          boolean flush, boolean saved) {
        if (config == null || !config.worldDataEnabled) {
            return true;
        }
        if (!saved) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_SKIPPED world={} reason=global_save_failed flush={}",
                    config.worldDataWorld, flush);
            return false;
        }
        return afterSaveAll(server, config, flush, true);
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
        final Settings settings = settingsForSave(config);
        if (settings == null) {
            return false;
        }
        return afterSaveAll(levelDataFile, settings, flush);
    }

    private static boolean afterSaveAll(Path levelDataFile, Settings settings, boolean flush) {
        final byte[] payload;
        try {
            payload = readRequiredFile(levelDataFile, NAME);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=local_read_failed error={}",
                    settings.world(), failure.toString());
            return false;
        }
        return publishOrWait(levelTarget(levelDataFile, settings), payload, settings, flush);
    }

    private static boolean publishOrWait(Target target, byte[] payload, Settings settings, boolean flush) {
        final Settings worldSettings = settings.withWorld(target.world());
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_size size={}",
                    target.world(), logName(target), payload == null ? -1 : payload.length);
            return false;
        }
        try {
            target.validator().validate(payload);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_invalid error={}",
                    target.world(), logName(target), failure.toString());
            return false;
        }
        if (!flush) {
            return submitAsyncPublish(target, payload, worldSettings) != null;
        }
        final PendingCapture capture = enqueueCapture(target, payload, worldSettings, true);
        if (capture == null) {
            return false;
        }
        // Flush captures are prioritised and may exceed the normal async queue bounds; the wait
        // budget accounts for any captures already queued ahead of this one.
        final long waitMillis = capture.flushWaitBudgetMillis;
        final CompletableFuture<Boolean> future = capture.completion;
        try {
            return future.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=flush_timeout timeoutMillis={}",
                    target.world(), logName(target), waitMillis);
            return false;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=flush_interrupted error={}",
                    target.world(), logName(target), failure.toString());
            return false;
        } catch (ExecutionException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=publisher_exception error={}",
                    target.world(), logName(target),
                    failure.getCause() == null ? failure.toString() : failure.getCause().toString());
            return false;
        }
    }

    /**
     * Awaits a batch of SavedData publish futures that were all enqueued by the caller before this
     * call. The budget is one shared deadline, not a per-target wait, and failures are reported
     * as a single result so SavedDataStorage can re-mark the affected data dirty. Futures are
     * never cancelled: a timed-out capture may still complete remotely and must be resolved by the
     * normal pending/marker path on the next attempt.
     */
    public static boolean awaitSavedDataPublishes(SavedDataContext context,
                                                  List<CompletableFuture<Boolean>> futures) {
        return awaitSavedDataPublishes(context, futures, MAX_SAVED_DATA_FLUSH_AWAIT_MILLIS);
    }

    public static boolean awaitSavedDataPublishes(SavedDataContext context,
                                                  List<CompletableFuture<Boolean>> futures,
                                                  long maxWaitMillis) {
        if (futures == null || futures.isEmpty()) {
            return true;
        }
        // A single SavedData flush cycle must not pin the save thread for minutes. The per-capture
        // wait budget remains an upper bound for publisher work, but the server-side batch await is
        // intentionally capped; unfinished futures stay in the publisher and are resolved by the
        // normal pending/marker path on the next save cycle (late completion is never cancelled).
        final long configuredBudget = context == null ? MAX_SAVED_DATA_FLUSH_AWAIT_MILLIS
                : Math.max(1000L, context.settings.timeout().toMillis() * 8L * Math.max(1, futures.size()));
        final long budgetMillis = Math.min(MAX_SAVED_DATA_FLUSH_AWAIT_MILLIS,
                Math.min(configuredBudget, Math.max(0L, maxWaitMillis)));
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMillis);
        boolean allOk = true;
        int timedOut = 0;
        int failed = 0;
        for (CompletableFuture<Boolean> future : futures) {
            final long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                timedOut++;
                allOk = false;
                continue;
            }
            try {
                if (!Boolean.TRUE.equals(future.get(remaining, TimeUnit.NANOSECONDS))) {
                    failed++;
                    allOk = false;
                }
            } catch (TimeoutException failure) {
                timedOut++;
                allOk = false;
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                allOk = false;
                timedOut++;
                break;
            } catch (ExecutionException failure) {
                failed++;
                allOk = false;
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FLUSH_AWAIT_FAILED world={} error={}",
                        context == null ? "-" : context.worldKey,
                        failure.getCause() == null ? failure.toString() : failure.getCause().toString());
            }
        }
        if (allOk) {
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_FLUSH_AWAIT world={} targets={} ok=true budget_ms={}",
                    context == null ? "-" : context.worldKey, futures.size(), budgetMillis);
        } else {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FLUSH_AWAIT world={} targets={} ok=false failed={} timedOut={} budget_ms={}",
                    context == null ? "-" : context.worldKey, futures.size(), failed, timedOut, budgetMillis);
        }
        if (timedOut > 0) {
            LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_FLUSH_LATE_COMPLETION world={} timedOut={} total={} ; futures are not cancelled and will be resolved by the next save cycle",
                    context == null ? "-" : context.worldKey, timedOut, futures.size());
        }
        return allOk;
    }

    private static Settings settingsForSave(ShreddedPaperConfiguration.Loom config) {
        try {
            return Settings.from(config);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} reason=config_invalid error={}",
                    config.worldDataWorld, failure.toString());
            return null;
        }
    }

    private static Settings settingsForStartup(ShreddedPaperConfiguration.Loom config, String world) {
        try {
            return Settings.from(config);
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_CONFIG_INVALID world={} error={}", world, failure.toString());
            throw failure;
        }
    }

    private static void logSaveAllSkipped(String world, boolean flush) {
        LOGGER.error("LOOM_WORLD_DATA_PUBLISH_SKIPPED world={} reason=save_all_failed flush={}", world, flush);
    }

    private static boolean activeSavedData(ShreddedPaperConfiguration.Loom config) {
        return config != null && config.worldDataEnabled && config.worldDataSaveddataEnabled;
    }

    /** Queues a coalesced asynchronous publish; returns null if the bounded queue rejects it. */
    private static PendingCapture submitAsyncPublish(Target target, byte[] payload, Settings settings) {
        return enqueueCapture(target, payload, settings, false);
    }

    private static CompletableFuture<Boolean> submitFlushPublish(Target target, byte[] payload, Settings settings) {
        final PendingCapture capture = enqueueCapture(target, payload, settings, true);
        return capture == null ? CompletableFuture.completedFuture(false) : capture.completion;
    }

    /** Package-visible level.dat wrappers retained for existing callers and tests. */
    static boolean submitAsyncPublish(Path levelDataFile, byte[] payload, Settings settings) {
        return submitAsyncPublish(levelTarget(levelDataFile, settings), payload, settings) != null;
    }

    /** Alias used by focused tests to retain the completion future for the latest capture. */
    static CompletableFuture<Boolean> submitAsyncPublishForTests(Path levelDataFile, byte[] payload,
                                                                 Settings settings) {
        final PendingCapture capture = submitAsyncPublish(levelTarget(levelDataFile, settings), payload, settings);
        return capture == null ? CompletableFuture.completedFuture(false) : capture.completion;
    }

    /** Queues a flush capture and returns a future completed with the publish of the latest bytes. */
    static CompletableFuture<Boolean> submitFlushPublish(Path levelDataFile, byte[] payload, Settings settings) {
        return submitFlushPublish(levelTarget(levelDataFile, settings), payload, settings);
    }

    private static PendingCapture enqueueCapture(Target target, byte[] payload, Settings settings, boolean flush) {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_size size={}",
                    target.world(), logName(target), payload == null ? -1 : payload.length);
            return null;
        }
        try {
            target.validator().validate(payload);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_invalid error={}",
                    target.world(), logName(target), failure.toString());
            return null;
        }
        final Settings worldSettings = settings.withWorld(target.world());
        configurePublisherThreads(worldSettings.publishThreads());
        final String key = worldSettings.sidecarAddress() + "\u0000" + worldSettings.nodeId() + "\u0000"
                + target.world() + "\u0000" + target.name() + "\u0000"
                + target.file().toAbsolutePath().normalize();
        final byte[] captured = payload.clone();
        final PendingCapture capture;
        boolean scheduleWorker = false;
        synchronized (QUEUE_LOCK) {
            if (shuttingDown) {
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={}{} reason=shutting_down",
                        target.world(), logName(target));
                return null;
            }
            final PendingCapture previous = PENDING_CAPTURES.get(key);
            final long nextBytes = pendingPublishBytes - (previous == null ? 0L : previous.payload.length)
                    + captured.length;
            if (!flush && previous == null && PENDING_CAPTURES.size() >= worldSettings.maxPendingPublishes()) {
                rejectedPublishes++;
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={}{} reason=max_pending_publishes depth={} coalesced={} rejected={}",
                        target.world(), logName(target), PENDING_CAPTURES.size(), coalescedPublishes,
                        rejectedPublishes);
                LoomGlobalWorldDataReadiness.recordQueueRejected(target.world(), target.name(), "max_pending_publishes");
                return null;
            }
            if (!flush && nextBytes > worldSettings.maxPendingBytes()) {
                rejectedPublishes++;
                LOGGER.warn("LOOM_WORLD_DATA_PUBLISH_QUEUE_REJECTED world={}{} reason=max_pending_bytes pendingBytes={} nextBytes={} coalesced={} rejected={}",
                        target.world(), logName(target), pendingPublishBytes, nextBytes, coalescedPublishes,
                        rejectedPublishes);
                LoomGlobalWorldDataReadiness.recordQueueRejected(target.world(), target.name(), "max_pending_bytes");
                return null;
            }
            final CompletableFuture<Boolean> completion = previous == null
                    ? new CompletableFuture<>() : previous.completion;
            final boolean flushPriority = flush || (previous != null && previous.flush);
            final boolean previousFlush = previous != null && previous.flush;
            if (flushPriority && !previousFlush) {
                queuedFlushPublishes++;
            }
            if (previous != null) {
                coalescedPublishes++;
                LOGGER.info("LOOM_WORLD_DATA_PUBLISH_QUEUE_COALESCED world={}{} depth={} pendingBytes={} coalesced={}",
                        target.world(), logName(target), PENDING_CAPTURES.size(), nextBytes, coalescedPublishes);
            }
            final long queued = PENDING_CAPTURES.size() + 1L;
            final long budget = Math.max(1000L, worldSettings.timeout().toMillis() * 8L
                    * Math.max(1L, queued));
            capture = new PendingCapture(key, target, captured, worldSettings, completion, flushPriority,
                    Math.min(budget, TimeUnit.MINUTES.toMillis(10L)));
            PENDING_CAPTURES.put(key, capture);
            pendingPublishBytes = nextBytes;
            maxQueuedPublishes = Math.max(maxQueuedPublishes, PENDING_CAPTURES.size());
            QUEUE_LOCK.notifyAll();
            final int desiredWorkers = Math.min(configuredPublishThreads,
                    PENDING_CAPTURES.size() + inFlightPublishes);
            if (activePublishWorkers < desiredWorkers) {
                activePublishWorkers++;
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
                        if (capture.flush) {
                            queuedFlushPublishes = Math.max(0, queuedFlushPublishes - 1);
                        }
                    }
                    activePublishWorkers = Math.max(0, activePublishWorkers - 1);
                    rejectedPublishes++;
                }
                capture.completion.complete(false);
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=publisher_rejected error={}",
                        target.world(), logName(target), failure.toString());
                return null;
            }
        }
        return capture;
    }

    private static void configurePublisherThreads(int threads) {
        if (threads < MIN_PUBLISH_THREADS || threads > MAX_PUBLISH_THREADS) {
            throw new IllegalArgumentException("loom.world-data-publish-threads must be "
                    + MIN_PUBLISH_THREADS + ".." + MAX_PUBLISH_THREADS);
        }
        if (threads == configuredPublishThreads) {
            return;
        }
        synchronized (PUBLISHER_LOCK) {
            if (threads == configuredPublishThreads) {
                return;
            }
            if (threads > configuredPublishThreads) {
                PUBLISHER.setMaximumPoolSize(threads);
                PUBLISHER.setCorePoolSize(threads);
            } else {
                PUBLISHER.setCorePoolSize(threads);
                PUBLISHER.setMaximumPoolSize(threads);
            }
            configuredPublishThreads = threads;
        }
    }

    private static void releasePublishWorkerLocked() {
        activePublishWorkers = Math.max(0, activePublishWorkers - 1);
        if (activePublishWorkers == 0 && PENDING_CAPTURES.isEmpty() && inFlightPublishes == 0) {
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_QUEUE_EMPTY depth=0 pendingBytes=0 coalesced={} rejected={} maxDepth={}",
                    coalescedPublishes, rejectedPublishes, maxQueuedPublishes);
        }
        QUEUE_LOCK.notifyAll();
    }

    private static void drainPublishQueue() {
        awaitPublishDrainGate();
        boolean released = false;
        try {
            for (;;) {
                final PendingCapture next;
                final String nextKey;
                synchronized (QUEUE_LOCK) {
                    if (PENDING_CAPTURES.isEmpty()) {
                        releasePublishWorkerLocked();
                        released = true;
                        return;
                    }
                    String candidate = null;
                    String asyncCandidate = null;
                    for (Map.Entry<String, PendingCapture> entry : PENDING_CAPTURES.entrySet()) {
                        if (IN_FLIGHT_KEYS.contains(entry.getKey())) {
                            continue;
                        }
                        if (entry.getValue().flush) {
                            candidate = entry.getKey();
                            break;
                        }
                        if (asyncCandidate == null) {
                            asyncCandidate = entry.getKey();
                        }
                    }
                    if (candidate == null && inFlightFlushPublishes == 0 && queuedFlushPublishes == 0) {
                        candidate = asyncCandidate;
                    }
                    if (candidate == null) {
                        // Either every queued target has an in-flight publish, or a flush capture is
                        // queued/in flight and lower-priority async captures must wait behind it. The
                        // queued-flush barrier keeps an async publish on another target from overtaking
                        // a flush whose own target is still publishing. Keep this worker available;
                        // completion/enqueue notifies QUEUE_LOCK.
                        try {
                            QUEUE_LOCK.wait(1000L);
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            releasePublishWorkerLocked();
                            released = true;
                            return;
                        }
                        continue;
                    }
                    nextKey = candidate;
                    next = PENDING_CAPTURES.remove(nextKey);
                    pendingPublishBytes -= next.payload.length;
                    inFlightPublishes++;
                    if (next.flush) {
                        queuedFlushPublishes = Math.max(0, queuedFlushPublishes - 1);
                        inFlightFlushPublishes++;
                    }
                    IN_FLIGHT_KEYS.add(nextKey);
                }
                boolean result = false;
                try {
                    result = publishTarget(next.target, next.payload, next.settings);
                } catch (Throwable failure) {
                    LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=worker_exception error={}",
                            next.target.world(), logName(next.target), failure.toString());
                } finally {
                    try {
                        next.completion.complete(result);
                    } finally {
                        synchronized (QUEUE_LOCK) {
                            inFlightPublishes--;
                            if (next.flush) {
                                inFlightFlushPublishes--;
                            }
                            IN_FLIGHT_KEYS.remove(nextKey);
                            QUEUE_LOCK.notifyAll();
                        }
                    }
                }
            }
        } finally {
            if (!released) {
                synchronized (QUEUE_LOCK) {
                    releasePublishWorkerLocked();
                }
            }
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
                if (activePublishWorkers == 0 && inFlightPublishes == 0 && PENDING_CAPTURES.isEmpty()) {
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

    static PublishQueueSnapshot publishQueueSnapshotForTests() {
        synchronized (QUEUE_LOCK) {
            return new PublishQueueSnapshot(activePublishWorkers, inFlightPublishes,
                    inFlightFlushPublishes, queuedFlushPublishes, IN_FLIGHT_KEYS.size(),
                    PENDING_CAPTURES.size());
        }
    }

    static boolean publishLevelData(Path levelDataFile, byte[] payload, Settings settings) {
        return publishTarget(levelTarget(levelDataFile, settings), payload, settings);
    }

    static boolean publishTarget(Target target, byte[] payload, Settings baseSettings) {
        final Settings settings = baseSettings.withWorld(target.world());
        final Object lock = PUBLISH_LOCKS.computeIfAbsent(pendingKey(settings, target.name()), ignored -> new Object());
        synchronized (lock) {
            LAST_PUBLISH_NEW_COMMIT.set(false);
            final boolean result;
            try {
                result = publishLocked(target, payload, settings);
            } catch (RuntimeException failure) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=unexpected error={}",
                        target.world(), logName(target), failure.toString(), failure);
                LoomGlobalWorldDataReadiness.recordPublishFailure(target.world(), target.name(), false, failure.toString());
                return false;
            }
            final boolean newCommit = Boolean.TRUE.equals(LAST_PUBLISH_NEW_COMMIT.get());
            if (result) {
                LoomGlobalWorldDataReadiness.recordPublishConfirmed(target.world(), target.name(), newCommit);
            } else {
                final boolean unconfirmed = PENDING_PUBLISHES.containsKey(pendingKey(settings, target.name()));
                LoomGlobalWorldDataReadiness.recordPublishFailure(target.world(), target.name(), unconfirmed, "publish failed");
            }
            return result;
        }
    }

    private static boolean publishLocked(Target target, byte[] payload, Settings settings) {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_size size={}",
                    target.world(), logName(target), payload == null ? -1 : payload.length);
            return false;
        }
        try {
            target.validator().validate(payload);
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=payload_invalid error={}",
                    target.world(), logName(target), failure.toString());
            return false;
        }
        final Path markerPath = markerPathFor(target.file(), target.name());
        final MarkerCheck marker = inspectMarker(markerPath, settings, target.name());
        if (marker.state() == MarkerState.INVALID) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=local_marker_invalid detail={}",
                    target.world(), logName(target), marker.reason());
            return false;
        }
        final String localChecksum = sha256Hex(payload);
        final Lease lease;
        try {
            lease = leaseKeeper(settings).ensureFresh();
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=lease_failed status={} error={}",
                    target.world(), logName(target), failure.getStatus().getCode(), failure.getMessage());
            return false;
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FENCED world={}{} reason=anchor_lease_invalid error={}",
                    target.world(), logName(target), failure.toString());
            return false;
        }
        try (WorldStoreClient client = new WorldStoreClient(settings.sidecarAddress(), settings.nodeId(),
                settings.timeout())) {
            return publishWithClient(client, lease.epoch(), marker, markerPath, localChecksum, payload, settings,
                    target);
        }
    }

    private static boolean publishWithClient(WorldStoreClient client, long epoch, MarkerCheck marker,
                                             Path markerPath, String localChecksum, byte[] payload,
                                             Settings settings, Target target) {
        final String pendingKey = pendingKey(settings, target.name());
        DataVersion resolvedBase = null;
        final PendingPublish current = PENDING_PUBLISHES.get(pendingKey);
        if (current != null) {
            if (!current.world().equals(target.world()) || !current.name().equals(target.name())) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=pending_key_mismatch",
                        target.world(), logName(target));
                return false;
            }
            final Resolution resolution = resolvePending(client, settings, epoch, current, target.name());
            if (resolution.outcome() == ResolutionOutcome.UNCONFIRMED) {
                return false;
            }
            if (resolution.outcome() == ResolutionOutcome.CONFLICT) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=pending_unresolved operation={}",
                        target.world(), logName(target), current.operationId());
                return false;
            }
            PENDING_PUBLISHES.remove(pendingKey);
            resolvedBase = resolution.version();
            if (localChecksum.equals(resolvedBase.checksum())) {
                if (!writeMarkerSafe(markerPath, settings, target.name(), resolvedBase, payload.length, "publish")) {
                    return false;
                }
                LOGGER.info("LOOM_WORLD_DATA_PUBLISHED world={}{} version={} sequence={} checksum={} size={} epoch={} resolvedPending=true",
                        target.world(), logName(target), resolvedBase.version(), resolvedBase.sequence(),
                        resolvedBase.checksum(), payload.length, epoch);
                LAST_PUBLISH_NEW_COMMIT.set(true);
                return true;
            }
        }

        final WorldStoreClient.WorldDataHead head;
        try {
            head = client.readWorldHead(target.world(), epoch);
        } catch (StatusRuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=head_read_failed status={} error={}",
                    target.world(), logName(target), failure.getStatus().getCode(), failure.getMessage());
            return false;
        }
        final WorldStoreClient.WorldDataNameHead entry = entryForName(head, target.name());
        final DataVersion authority = entry == null ? null : fromHeadEntry(entry);
        if (resolvedBase != null && (authority == null || !authority.equals(resolvedBase))) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=pending_base_not_current operationBaseVersion={} headVersion={}",
                    target.world(), logName(target), resolvedBase.version(),
                    authority == null ? -1 : authority.version());
            return false;
        }
        if (authority != null && localChecksum.equals(authority.checksum())) {
            if (marker.state() == MarkerState.VALID && marker.version().version() > authority.version()) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=local_ahead localVersion={} remoteVersion={}",
                        target.world(), logName(target), marker.version().version(), authority.version());
                return false;
            }
            if (!writeMarkerSafe(markerPath, settings, target.name(), authority, payload.length, "publish")) {
                return false;
            }
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_SKIPPED world={}{} reason=already_current version={} sequence={} checksum={}",
                    target.world(), logName(target), authority.version(), authority.sequence(), authority.checksum());
            return true;
        }
        if (resolvedBase == null && authority != null
                && (marker.state() != MarkerState.VALID || !marker.version().equals(authority))) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=authority_mismatch localVersion={} remoteVersion={} localChecksum={} remoteChecksum={}",
                    target.world(), logName(target),
                    marker.state() == MarkerState.VALID ? marker.version().version() : -1,
                    authority.version(),
                    marker.state() == MarkerState.VALID ? marker.version().checksum() : "-",
                    authority.checksum());
            return false;
        }
        if (authority == null && marker.state() == MarkerState.VALID) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=remote_missing_local_applied localVersion={}",
                    target.world(), logName(target), marker.version().version());
            return false;
        }

        final long previousSequence = authority == null ? 0L : authority.sequence();
        final UUID operationId = UUID.randomUUID();
        PENDING_PUBLISHES.put(pendingKey, new PendingPublish(target.world(), target.name(), operationId,
                previousSequence, payload.clone(), localChecksum));
        final WorldStoreClient.WorldDataCommit commit;
        try {
            commit = client.commitWorldData(target.world(), target.name(), epoch, operationId, previousSequence,
                    payload);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={}{} operation={} previousSequence={} checksum={} code={} error={}",
                        target.world(), logName(target), operationId, previousSequence, localChecksum, code,
                        failure.getMessage());
                return false;
            }
            PENDING_PUBLISHES.remove(pendingKey);
            if (code == Status.Code.ABORTED || code == Status.Code.ALREADY_EXISTS) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={}{} reason=version_conflict operation={} previousSequence={} code={} error={}",
                        target.world(), logName(target), operationId, previousSequence, code, failure.getMessage());
            } else if (code == Status.Code.FAILED_PRECONDITION || code == Status.Code.PERMISSION_DENIED) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FENCED world={}{} operation={} previousSequence={} code={} error={}",
                        target.world(), logName(target), operationId, previousSequence, code, failure.getMessage());
            } else {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={}{} reason=commit_rejected operation={} previousSequence={} code={} error={}",
                        target.world(), logName(target), operationId, previousSequence, code, failure.getMessage());
            }
            return false;
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={}{} operation={} previousSequence={} checksum={} reason=response_invalid error={}",
                    target.world(), logName(target), operationId, previousSequence, localChecksum, failure.toString());
            return false;
        }
        final DataVersion committed = fromCommit(commit);
        if (!localChecksum.equals(committed.checksum())
                || authority != null && committed.version() <= authority.version()
                || committed.sequence() != previousSequence + 1) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={}{} operation={} previousSequence={} reason=receipt_mismatch version={} sequence={} checksum={}",
                    target.world(), logName(target), operationId, previousSequence, committed.version(),
                    committed.sequence(), committed.checksum());
            return false;
        }
        PENDING_PUBLISHES.remove(pendingKey);
        if (!writeMarkerSafe(markerPath, settings, target.name(), committed, payload.length, "publish")) {
            return false;
        }
        LOGGER.info("LOOM_WORLD_DATA_PUBLISHED world={}{} version={} sequence={} checksum={} size={} epoch={} previousSequence={}",
                target.world(), logName(target), committed.version(), committed.sequence(), committed.checksum(),
                payload.length, epoch, previousSequence);
        LAST_PUBLISH_NEW_COMMIT.set(true);
        return true;
    }

    private static Resolution resolvePending(WorldStoreClient client, Settings settings, long epoch,
                                             PendingPublish current, String name) {
        final WorldStoreClient.WorldDataSnapshot snapshot;
        try {
            snapshot = client.readWorldData(settings.world(), name, epoch);
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                if (current.previousSequence() != 0L) {
                    LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} name={} reason=pending_predecessor_missing operation={} previousSequence={}",
                            settings.world(), name, current.operationId(), current.previousSequence());
                    return Resolution.conflict();
                }
                return retryPendingCommit(client, settings, epoch, current, name);
            }
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} name={} operation={} previousSequence={} reason=pending_read_failed code={} error={}",
                        settings.world(), name, current.operationId(), current.previousSequence(), code,
                        failure.getMessage());
                return Resolution.unconfirmed();
            }
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_FAILED world={} name={} operation={} reason=pending_read_failed code={} error={}",
                    settings.world(), name, current.operationId(), code, failure.getMessage());
            return Resolution.conflict();
        }
        final WorldStoreClient.WorldDataCommit receipt = snapshot.receipt();
        final DataVersion version = fromCommit(receipt);
        if (receipt.operationId().equals(current.operationId())
                && current.checksum().equals(version.checksum())) {
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_RESOLVED world={} name={} operation={} version={} sequence={}",
                    settings.world(), name, current.operationId(), version.version(), version.sequence());
            return Resolution.resolved(version);
        }
        // A commit can time out before the server applies it. In that case the durable head
        // remains at exactly the pending operation's previousSequence (with the prior operation's
        // id). Retry the same operationId and payload; the WorldStore commit is idempotent by
        // operationId, so a retry either applies once or returns the already-applied receipt.
        // Only treat a different/advanced head as a terminal conflict.
        if (!receipt.operationId().equals(current.operationId())
                && version.sequence() == current.previousSequence()) {
            LOGGER.info("LOOM_WORLD_DATA_PUBLISH_PENDING_RETRY world={} name={} operation={} previousSequence={} currentVersion={} currentSequence={}",
                    settings.world(), name, current.operationId(), current.previousSequence(),
                    receipt.version(), receipt.sequence());
            return retryPendingCommit(client, settings, epoch, current, name);
        }
        LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} name={} reason=pending_not_head operation={} currentVersion={} currentSequence={}",
                settings.world(), name, current.operationId(), receipt.version(), receipt.sequence());
        return Resolution.conflict();
    }

    private static Resolution retryPendingCommit(WorldStoreClient client, Settings settings, long epoch,
                                                 PendingPublish current, String name) {
        final WorldStoreClient.WorldDataCommit commit;
        try {
            commit = client.commitWorldData(settings.world(), name, epoch, current.operationId(),
                    current.previousSequence(), current.payload());
        } catch (StatusRuntimeException failure) {
            final Status.Code code = failure.getStatus().getCode();
            if (isUnconfirmed(code)) {
                LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} name={} operation={} previousSequence={} reason=pending_retry_unconfirmed code={} error={}",
                        settings.world(), name, current.operationId(), current.previousSequence(), code,
                        failure.getMessage());
                return Resolution.unconfirmed();
            }
            PENDING_PUBLISHES.remove(pendingKey(settings, name));
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_CONFLICT world={} name={} reason=pending_retry_rejected operation={} previousSequence={} code={} error={}",
                    settings.world(), name, current.operationId(), current.previousSequence(), code,
                    failure.getMessage());
            return Resolution.conflict();
        } catch (RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} name={} operation={} previousSequence={} reason=pending_retry_response_invalid error={}",
                    settings.world(), name, current.operationId(), current.previousSequence(), failure.toString());
            return Resolution.unconfirmed();
        }
        final DataVersion version = fromCommit(commit);
        if (!current.checksum().equals(version.checksum())
                || version.sequence() != current.previousSequence() + 1) {
            LOGGER.error("LOOM_WORLD_DATA_PUBLISH_UNCONFIRMED world={} name={} operation={} previousSequence={} reason=pending_retry_receipt_mismatch version={} sequence={}",
                    settings.world(), name, current.operationId(), current.previousSequence(), version.version(),
                    version.sequence());
            return Resolution.unconfirmed();
        }
        LOGGER.info("LOOM_WORLD_DATA_PUBLISH_RESOLVED world={} name={} operation={} version={} sequence={} retried=true",
                settings.world(), name, current.operationId(), version.version(), version.sequence());
        return Resolution.resolved(version);
    }

    private static void restore(Target target, Settings baseSettings) throws IOException {
        final Settings settings = baseSettings.withWorld(target.world());
        final Path file = target.file();
        final Path markerPath = markerPathFor(file, target.name());
        final MarkerCheck marker = inspectMarker(markerPath, settings, target.name());
        if (marker.state() == MarkerState.INVALID) {
            throw failRestore(target, marker, "local_marker_invalid", marker.reason());
        }
        final byte[] local = readOptionalFile(file, target.name());
        final String localChecksum = local == null ? null : sha256Hex(local);
        final RemoteData remote;
        try {
            remote = fetchRemote(settings, target.name());
        } catch (RemoteFailure failure) {
            if (failure.unavailable() && target.fallbackAllowed() && settings.restoreFallback()
                    && canUseLocalFallback(marker, local, localChecksum)) {
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_FALLBACK world={}{} reason=remote_unavailable detail={}",
                        target.world(), logName(target), failure.getMessage());
                return;
            }
            throw failRestore(target, marker, failure.unavailable() ? "remote_unavailable" : "remote_rejected",
                    failure.getMessage());
        }
        if (remote.version() == null) {
            if (local == null && marker.state() == MarkerState.ABSENT) {
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={}{} reason=no_remote_fresh",
                        target.world(), logName(target));
                return;
            }
            if (target.fallbackAllowed() && settings.restoreFallback()
                    && canUseLocalFallback(marker, local, localChecksum)) {
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_FALLBACK world={}{} reason=no_remote localVersion={}",
                        target.world(), logName(target),
                        marker.state() == MarkerState.VALID ? marker.version().version() : -1);
                return;
            }
            throw failRestore(target, marker, "remote_missing", "localPresent=" + (local != null));
        }
        final DataVersion remoteVersion = remote.version();
        final byte[] remotePayload = remote.payload();
        if (remotePayload == null || remotePayload.length == 0 || remotePayload.length > MAX_PAYLOAD_BYTES) {
            throw failRestore(target, marker, "remote_invalid",
                    "payloadSize=" + (remotePayload == null ? -1 : remotePayload.length));
        }
        if (!remoteVersion.checksum().equals(sha256Hex(remotePayload))) {
            throw failRestore(target, marker, "remote_invalid", "payload_checksum_mismatch");
        }
        try {
            target.validator().validate(remotePayload);
        } catch (IOException | RuntimeException failure) {
            throw failRestore(target, marker, "remote_invalid", failure.getMessage());
        }
        if (marker.state() == MarkerState.ABSENT) {
            if (local == null) {
                applyRestored(target, settings, markerPath, remoteVersion, remotePayload);
                LOGGER.info("LOOM_WORLD_DATA_RESTORED world={}{} version={} sequence={} checksum={} size={} epoch={} previousVersion=-1",
                        target.world(), logName(target), remoteVersion.version(), remoteVersion.sequence(),
                        remoteVersion.checksum(), remotePayload.length, remoteVersion.writtenEpoch());
                return;
            }
            if (localChecksum.equals(remoteVersion.checksum())) {
                writeMarker(markerPath, settings, target.name(), remoteVersion, remotePayload.length);
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={}{} reason=marker_initialized version={} checksum={}",
                        target.world(), logName(target), remoteVersion.version(), remoteVersion.checksum());
                return;
            }
            throw failRestore(target, marker, "local_untracked_conflict",
                    "localChecksum=" + localChecksum + " remoteChecksum=" + remoteVersion.checksum());
        }
        if (local == null) {
            throw failRestore(target, marker, "local_missing",
                    "markerVersion=" + marker.version().version());
        }
        final DataVersion applied = marker.version();
        if (!localChecksum.equals(applied.checksum())) {
            // A crash between replacing the local file and updating its marker is a normal window.
            // Recover the marker when the local bytes already equal the validated remote payload,
            // even when the payload (and therefore marker size) changed length. Marker size is
            // not used as a pre-check so this recovery is reachable for different-length saves.
            if (localChecksum.equals(remoteVersion.checksum()) && applied.version() <= remoteVersion.version()) {
                writeMarker(markerPath, settings, target.name(), remoteVersion, local.length);
                LOGGER.warn("LOOM_WORLD_DATA_RESTORE_MARKER_RECOVERED world={}{} version={} checksum={}",
                        target.world(), logName(target), remoteVersion.version(), remoteVersion.checksum());
                return;
            }
            // Failed saves/shutdown can write a newer local file without advancing its marker
            // (for example Minecraft writes level.dat before afterSaveAll, while afterSaveAll
            // skips publishing when super.saveAllChunks reports failure). The remote head is
            // still the confirmed version at (or ahead of) the marker. Preserve the divergent
            // local bytes in quarantine and restore the confirmed remote payload; confirmed data
            // is never discarded and marker-ahead/remote-conflict cases remain fail-closed.
            if (recoverDivergedLocalFromConfirmedRemote(target, settings, markerPath, marker,
                    localChecksum, remoteVersion, remotePayload)) {
                return;
            }
            quarantineLocal(target);
            throw failRestore(target, marker, "local_corrupt",
                    "localChecksum=" + localChecksum + " markerChecksum=" + applied.checksum());
        }
        try {
            target.validator().validate(local);
        } catch (IOException | RuntimeException failure) {
            quarantineLocal(target);
            throw failRestore(target, marker, "local_corrupt", "localPayload=" + failure.getMessage());
        }
        if (marker.size() >= 0 && marker.size() != local.length) {
            quarantineLocal(target);
            throw failRestore(target, marker, "local_corrupt",
                    "localSize=" + local.length + " markerSize=" + marker.size());
        }
        if (applied.version() > remoteVersion.version()) {
            throw failRestore(target, marker, "local_ahead",
                    "localVersion=" + applied.version() + " remoteVersion=" + remoteVersion.version());
        }
        if (applied.version() == remoteVersion.version()) {
            if (applied.equals(remoteVersion)) {
                LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={}{} reason=applied version={} sequence={} checksum={}",
                        target.world(), logName(target), applied.version(), applied.sequence(), applied.checksum());
                return;
            }
            throw failRestore(target, marker, "remote_conflict",
                    "localVersion=" + applied.version() + " remoteVersion=" + remoteVersion.version());
        }
        if (applied.checksum().equals(remoteVersion.checksum())) {
            writeMarker(markerPath, settings, target.name(), remoteVersion, local.length);
            LOGGER.info("LOOM_WORLD_DATA_RESTORE_SKIPPED world={}{} reason=same_content version={} previousVersion={}",
                    target.world(), logName(target), remoteVersion.version(), applied.version());
            return;
        }
        applyRestored(target, settings, markerPath, remoteVersion, remotePayload);
        LOGGER.info("LOOM_WORLD_DATA_RESTORED world={}{} version={} sequence={} checksum={} size={} epoch={} previousVersion={}",
                target.world(), logName(target), remoteVersion.version(), remoteVersion.sequence(),
                remoteVersion.checksum(), remotePayload.length, remoteVersion.writtenEpoch(), applied.version());
    }

    private static void applyRestored(Target target, Settings settings, Path markerPath, DataVersion version,
                                      byte[] payload) throws IOException {
        if (target.levelData()) {
            replaceLevelDataAtomically(target.file(), payload);
        } else {
            replaceSavedDataAtomically(target.file(), payload);
        }
        writeMarker(markerPath, settings, target.name(), version, payload.length);
    }

    private static RemoteData fetchRemote(Settings settings, String name) {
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
            final WorldStoreClient.WorldDataNameHead entry = entryForName(head, name);
            if (entry == null) {
                return new RemoteData(null, null);
            }
            final WorldStoreClient.WorldDataSnapshot snapshot;
            try {
                snapshot = journal.readWorldData(settings.world(), name, epoch);
            } catch (StatusRuntimeException failure) {
                throw classifyRemote("worlddata.read", failure);
            }
            final DataVersion receipt = fromCommit(snapshot.receipt());
            if (!receipt.equals(fromHeadEntry(entry))) {
                throw new RemoteFailure(false, "world-data head and read receipt disagree for " + name);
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

    /**
     * Recover a divergent local copy only when the validated remote head is confirmed at or
     * ahead of the local marker. The divergent local bytes are copied to quarantine first; the
     * confirmed remote payload is then restored atomically. A marker ahead of remote, a
     * same-version differing remote, an invalid marker, or unavailable/invalid remote remain
     * fail-closed.
     */
    private static boolean recoverDivergedLocalFromConfirmedRemote(Target target, Settings settings,
                                                                  Path markerPath, MarkerCheck marker,
                                                                  String localChecksum, DataVersion remoteVersion,
                                                                  byte[] remotePayload) throws IOException {
        // Level data is written by the server before afterSaveAll can skip publication on a failed
        // save, so a divergent level.dat is a normal failed-save/shutdown artifact. SavedData keeps
        // its existing fail-closed conflict behavior (its own .loom-backup compatibility remains).
        if (!target.levelData()) {
            return false;
        }
        final DataVersion applied = marker.version();
        if (remoteVersion == null) {
            return false;
        }
        if (remoteVersion.version() < applied.version()) {
            return false;
        }
        if (remoteVersion.version() == applied.version()
                && !remoteVersion.checksum().equals(applied.checksum())) {
            return false;
        }
        if (!quarantineLocal(target)) {
            throw failRestore(target, marker, "local_quarantine_failed",
                    "unable to preserve divergent local copy before restoring confirmed remote");
        }
        LOGGER.warn("LOOM_WORLD_DATA_RESTORE_LOCAL_DIVERGED world={}{} reason=unpublished_or_partial_local markerVersion={} markerChecksum={} localChecksum={} remoteVersion={} remoteChecksum={} action=quarantine_local_restore_confirmed_remote",
                target.world(), logName(target), applied.version(), applied.checksum(), localChecksum,
                remoteVersion.version(), remoteVersion.checksum());
        applyRestored(target, settings, markerPath, remoteVersion, remotePayload);
        LOGGER.info("LOOM_WORLD_DATA_RESTORED world={}{} version={} sequence={} checksum={} size={} epoch={} previousVersion={} recoveredLocalDivergence=true",
                target.world(), logName(target), remoteVersion.version(), remoteVersion.sequence(),
                remoteVersion.checksum(), remotePayload.length, remoteVersion.writtenEpoch(), applied.version());
        return true;
    }

    private static IllegalStateException failRestore(Target target, MarkerCheck marker, String reason,
                                                     String detail) {
        final long localVersion = marker != null && marker.state() == MarkerState.VALID
                ? marker.version().version() : -1L;
        LOGGER.error("LOOM_WORLD_DATA_RESTORE_FAILED world={} name={} reason={} localMarker={} localVersion={} detail={}",
                target.world(), target.name(), reason, marker == null ? "unknown" : marker.state(), localVersion,
                detail);
        return new IllegalStateException("Loom WorldData restore failed: " + reason + " (" + detail + ")");
    }

    private static String logName(Target target) {
        return target.levelData() ? "" : " name=" + target.name();
    }

    static Path markerPath(Path levelDataFile) {
        return levelDataFile.resolveSibling(MARKER_NAME);
    }

    static Path markerPathFor(Path file, String name) {
        if (NAME.equals(name)) {
            return markerPath(file);
        }
        final String fileName = file.getFileName() == null ? "saveddata" : file.getFileName().toString();
        return file.resolveSibling(".loom-world-data-" + fileName.replaceAll("[^A-Za-z0-9_.-]", "_")
                + ".properties");
    }

    static MarkerCheck inspectMarker(Path markerPath, Settings settings) {
        return inspectMarker(markerPath, settings, NAME);
    }

    static MarkerCheck inspectMarker(Path markerPath, Settings settings, String name) {
        if (!Files.exists(markerPath, LinkOption.NOFOLLOW_LINKS)) {
            return new MarkerCheck(MarkerState.ABSENT, null, "marker_missing", -1L);
        }
        if (!Files.isRegularFile(markerPath, LinkOption.NOFOLLOW_LINKS)) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_not_regular", -1L);
        }
        final Properties properties = new Properties();
        try (var reader = Files.newBufferedReader(markerPath, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException | RuntimeException failure) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_unreadable", -1L);
        }
        if (!Integer.toString(FORMAT).equals(properties.getProperty("format"))
                || !settings.world().equals(properties.getProperty("world"))
                || !name.equals(properties.getProperty("name"))) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_identity_invalid", -1L);
        }
        final long version;
        final long sequence;
        final long writtenEpoch;
        try {
            version = Long.parseLong(properties.getProperty("version", "0"));
            sequence = Long.parseLong(properties.getProperty("sequence", "0"));
            writtenEpoch = Long.parseLong(properties.getProperty("writtenEpoch", "0"));
        } catch (NumberFormatException failure) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_numbers_invalid", -1L);
        }
        final String checksum = properties.getProperty("checksum", "");
        final String writer = properties.getProperty("writerNodeId", "");
        if (version <= 0L || sequence <= 0L || writtenEpoch <= 0L
                || !CHECKSUM.matcher(checksum).matches() || !NODE_ID.matcher(writer).matches()) {
            return new MarkerCheck(MarkerState.INVALID, null, "marker_fields_invalid", -1L);
        }
        long size = -1L;
        final String sizeProperty = properties.getProperty("size");
        if (sizeProperty != null) {
            try {
                size = Long.parseLong(sizeProperty);
            } catch (NumberFormatException failure) {
                return new MarkerCheck(MarkerState.INVALID, null, "marker_size_invalid", -1L);
            }
            if (size <= 0L || size > MAX_PAYLOAD_BYTES) {
                return new MarkerCheck(MarkerState.INVALID, null, "marker_size_invalid", -1L);
            }
        }
        return new MarkerCheck(MarkerState.VALID,
                new DataVersion(version, sequence, checksum, writtenEpoch, writer), "ok", size);
    }

    static void writeMarker(Path markerPath, Settings settings, DataVersion version) throws IOException {
        writeMarker(markerPath, settings, NAME, version, -1L);
    }

    static void writeMarker(Path markerPath, Settings settings, String name, DataVersion version, long size)
            throws IOException {
        final StringBuilder text = new StringBuilder();
        text.append("format=").append(FORMAT).append('\n')
                .append("world=").append(settings.world()).append('\n')
                .append("name=").append(name).append('\n')
                .append("version=").append(version.version()).append('\n')
                .append("sequence=").append(version.sequence()).append('\n')
                .append("checksum=").append(version.checksum()).append('\n')
                .append("writtenEpoch=").append(version.writtenEpoch()).append('\n')
                .append("writerNodeId=").append(version.writerNodeId()).append('\n');
        if (size > 0L) {
            text.append("size=").append(size).append('\n');
        }
        writeBytesAtomically(markerPath, text.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static boolean writeMarkerSafe(Path markerPath, Settings settings, String name, DataVersion version,
                                           long size, String stage) {
        try {
            writeMarker(markerPath, settings, name, version, size);
            return true;
        } catch (IOException failure) {
            LOGGER.error("LOOM_WORLD_DATA_MARKER_WRITE_FAILED world={} name={} stage={} version={} error={}",
                    settings.world(), name, stage, version.version(), failure.toString());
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

    /**
     * Replaces one SavedData file atomically and keeps the previous local contents in
     * {@code <file>.loom-backup}. Atomic rename is required; an unsupported filesystem fails
     * closed rather than falling back to a non-atomic overwrite.
     */
    private static void replaceSavedDataAtomically(Path savedDataFile, byte[] payload) throws IOException {
        final Path absolute = savedDataFile.toAbsolutePath().normalize();
        final Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("SavedData file has no parent directory: " + absolute);
        }
        Files.createDirectories(parent);
        final Path backup = absolute.resolveSibling(absolute.getFileName().toString() + ".loom-backup");
        if (Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(absolute, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("SavedData path is not a regular file: " + absolute);
            }
            final Path tempBackup = Files.createTempFile(parent, "." + absolute.getFileName() + "-backup-", ".tmp");
            try {
                Files.copy(absolute, tempBackup, StandardCopyOption.REPLACE_EXISTING);
                forceFile(tempBackup);
                Files.move(tempBackup, backup, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(tempBackup);
            }
            forceDirectory(parent);
        }
        Path temporaryNew = writeTempForced(parent, "." + absolute.getFileName() + "-loom-new-", payload);
        try {
            Files.move(temporaryNew, absolute, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            temporaryNew = null;
            forceDirectory(parent);
        } finally {
            if (temporaryNew != null) {
                Files.deleteIfExists(temporaryNew);
            }
        }
    }

    /**
     * Copies the current local file to a unique quarantine sibling. Returns false when the copy
     * or its durability sync fails; recovery callers must fail closed instead of replacing the
     * only local copy after an unsuccessful quarantine.
     */
    private static boolean quarantineLocal(Target target) {
        try {
            final Path file = target.file();
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                return true;
            }
            final Path quarantine = file.resolveSibling(file.getFileName().toString()
                    + ".loom-quarantine-" + System.currentTimeMillis() + "-"
                    + UUID.randomUUID().toString().substring(0, 8));
            Files.copy(file, quarantine, StandardCopyOption.REPLACE_EXISTING);
            forceFile(quarantine);
            forceDirectory(quarantine.getParent());
            LOGGER.warn("LOOM_WORLD_DATA_LOCAL_QUARANTINED world={} name={} quarantine={}",
                    target.world(), target.name(), quarantine.getFileName());
            return true;
        } catch (IOException | RuntimeException failure) {
            LOGGER.error("LOOM_WORLD_DATA_LOCAL_QUARANTINE_FAILED world={} name={} error={}",
                    target.world(), target.name(), failure.toString());
            return false;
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
                throw new IOException("atomic rename is required for Loom WorldData markers: " + absolute, failure);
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

    private static byte[] readOptionalFile(Path file, String name) throws IOException {
        if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException(name + " is not a regular file");
        }
        final long size = Files.size(file);
        if (size <= 0L || size > MAX_PAYLOAD_BYTES) {
            throw new IOException("invalid local " + name + " size " + size);
        }
        return Files.readAllBytes(file);
    }

    private static byte[] readRequiredFile(Path file, String name) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException(name + " is missing or not a regular file");
        }
        final long size = Files.size(file);
        if (size <= 0L || size > MAX_PAYLOAD_BYTES) {
            throw new IOException("invalid " + name + " size " + size);
        }
        return Files.readAllBytes(file);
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

    private static Target levelTarget(Path levelDataFile, Settings settings) {
        return new Target(settings.world(), NAME, levelDataFile, true, true, NO_VALIDATION);
    }

    private static String pendingKey(Settings settings, String name) {
        return settings.sidecarAddress() + "\u0000" + settings.nodeId() + "\u0000" + settings.world()
                + "\u0000" + name;
    }

    static String globalSavedDataRelativePath(String savedDataId) {
        return SAVED_DATA_PREFIX + savedDataFileSuffix(savedDataId);
    }

    static String dimensionSavedDataRelativePath(String dimensionId, String savedDataId) {
        return DIMENSION_SAVED_DATA_PREFIX + dimensionDirectory(dimensionId) + "/data/" + savedDataFileSuffix(savedDataId);
    }

    private static String dimensionDirectory(String dimensionId) {
        final int colon = dimensionId.indexOf(':');
        if (colon <= 0 || colon == dimensionId.length() - 1) {
            throw new IllegalArgumentException("Invalid dimension identifier: " + dimensionId);
        }
        final String namespace = dimensionId.substring(0, colon);
        final String path = dimensionId.substring(colon + 1);
        if (!namespace.matches("[a-z0-9_.-]+") || !path.matches("[a-z0-9_./-]+")) {
            throw new IllegalArgumentException("Invalid dimension identifier: " + dimensionId);
        }
        requireSafeRelativePath(path, "Invalid dimension identifier: " + dimensionId);
        return namespace + "/" + path;
    }

    private static String savedDataFileSuffix(String savedDataId) {
        if (savedDataId == null || !SAVED_DATA_ID.matcher(savedDataId).matches()) {
            throw new IllegalArgumentException("Invalid SavedData identifier: " + savedDataId);
        }
        final int colon = savedDataId.indexOf(':');
        final String namespace = savedDataId.substring(0, colon);
        final String path = savedDataId.substring(colon + 1);
        if (!namespace.matches("[a-z0-9_.-]+") || !path.matches("[a-z0-9_./-]+")) {
            throw new IllegalArgumentException("Invalid SavedData identifier: " + savedDataId);
        }
        requireSafeRelativePath(path, "Invalid SavedData identifier: " + savedDataId);
        return namespace + "/" + path + ".dat";
    }

    private static void requireSafeRelativePath(String path, String message) {
        if (path.isEmpty() || path.startsWith("/") || path.endsWith("/") || path.contains("//")
                || path.contains("\\")) {
            throw new IllegalArgumentException(message);
        }
        for (String segment : path.split("/")) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw new IllegalArgumentException(message);
            }
        }
    }

    private static Path resolveUnderRoot(Path root, String relative) {
        final Path resolved = root.resolve(relative).normalize();
        if (!resolved.startsWith(root)) {
            throw new IllegalArgumentException("WorldData path escapes world root: " + relative);
        }
        return resolved;
    }

    private static String toPosixRelative(Path relative) {
        final String text = relative.toString().replace('\\', '/');
        if (text.startsWith("/") || text.contains("..")) {
            throw new IllegalArgumentException("Unsafe relative path: " + text);
        }
        return text;
    }

    private static List<String> sorted(Set<String> values) {
        final List<String> list = new ArrayList<>(values);
        list.sort(Comparator.naturalOrder());
        return list;
    }

    static Lease readinessLease(String world) {
        synchronized (LEASE_LOCK) {
            for (LoomWorldDataLeaseKeeper keeper : LEASE_KEEPERS.values()) {
                if (keeper.world().equals(world)) {
                    return keeper.currentLease();
                }
            }
            return null;
        }
    }

    static long readinessLeaseLostCount(String world) {
        long lost = 0L;
        synchronized (LEASE_LOCK) {
            for (LoomWorldDataLeaseKeeper keeper : LEASE_KEEPERS.values()) {
                if (keeper.world().equals(world)) {
                    lost += keeper.lostCount();
                }
            }
        }
        return lost;
    }

    static int readinessPendingCount() {
        int pending = PENDING_PUBLISHES.size();
        synchronized (QUEUE_LOCK) {
            pending += PENDING_CAPTURES.size() + inFlightPublishes;
        }
        return pending;
    }

    /** Stops the WorldData anchor keepers and drops any queued asynchronous captures at exit. */
    public static void shutdown() {
        LoomGlobalWorldDataReadinessServer.stop();
        final int queuedDropped;
        synchronized (QUEUE_LOCK) {
            if (shuttingDown) {
                return;
            }
            shuttingDown = true;
            queuedDropped = PENDING_CAPTURES.size();
            for (PendingCapture capture : PENDING_CAPTURES.values()) {
                capture.completion.complete(false);
            }
            PENDING_CAPTURES.clear();
            queuedFlushPublishes = 0;
            pendingPublishBytes = 0L;
            QUEUE_LOCK.notifyAll();
        }
        boolean inFlightTimedOut = false;
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        synchronized (QUEUE_LOCK) {
            while (inFlightPublishes > 0) {
                final long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0L) {
                    inFlightTimedOut = true;
                    break;
                }
                try {
                    QUEUE_LOCK.wait(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    inFlightTimedOut = true;
                    break;
                }
            }
        }
        synchronized (LEASE_LOCK) {
            for (Map.Entry<String, LoomWorldDataLeaseKeeper> entry : LEASE_KEEPERS.entrySet()) {
                try {
                    entry.getValue().close();
                } catch (RuntimeException failure) {
                    LOGGER.error("LOOM_WORLD_DATA_ANCHOR_CLOSE_FAILED world={} error={}",
                            entry.getKey(), failure.toString());
                }
            }
            LEASE_KEEPERS.clear();
        }
        LOGGER.info("LOOM_WORLD_DATA_SHUTDOWN queuedDropped={} inFlightTimedOut={} coalesced={} rejected={}",
                queuedDropped, inFlightTimedOut, coalescedPublishes, rejectedPublishes);
    }

    static void resetForTests() {
        awaitPublishQueueIdleForTests(5000L);
        publishDrainGate = null;
        PENDING_PUBLISHES.clear();
        synchronized (QUEUE_LOCK) {
            for (PendingCapture capture : PENDING_CAPTURES.values()) {
                capture.completion.complete(false);
            }
            PENDING_CAPTURES.clear();
            IN_FLIGHT_KEYS.clear();
            pendingPublishBytes = 0L;
            activePublishWorkers = 0;
            inFlightPublishes = 0;
            inFlightFlushPublishes = 0;
            queuedFlushPublishes = 0;
            coalescedPublishes = 0L;
            rejectedPublishes = 0L;
            maxQueuedPublishes = 0;
            shuttingDown = false;
        }
        synchronized (LEASE_LOCK) {
            for (Map.Entry<String, LoomWorldDataLeaseKeeper> entry : LEASE_KEEPERS.entrySet()) {
                try {
                    entry.getValue().close();
                } catch (RuntimeException failure) {
                    LOGGER.error("LOOM_WORLD_DATA_ANCHOR_CLOSE_FAILED world={} error={}",
                            entry.getKey(), failure.toString());
                }
            }
            LEASE_KEEPERS.clear();
        }
    }

    /**
     * Immutable context attached to one global or per-dimension SavedDataStorage. Disabled
     * configurations never attach a context, which preserves legacy SavedData behavior.
     */
    public static final class SavedDataContext {
        final Path worldRoot;
        final String worldKey;
        final boolean dimensionStorage;
        final Settings settings;

        SavedDataContext(Path worldRoot, String worldKey, boolean dimensionStorage, Settings settings) {
            this.worldRoot = Objects.requireNonNull(worldRoot, "worldRoot").toAbsolutePath().normalize();
            this.worldKey = Objects.requireNonNull(worldKey, "worldKey");
            this.dimensionStorage = dimensionStorage;
            this.settings = Objects.requireNonNull(settings, "settings");
        }
    }

    enum MarkerState {
        ABSENT,
        VALID,
        INVALID
    }

    record MarkerCheck(MarkerState state, DataVersion version, String reason, long size) {
    }

    record DataVersion(long version, long sequence, String checksum, long writtenEpoch, String writerNodeId) {
        DataVersion {
            Objects.requireNonNull(checksum, "checksum");
            Objects.requireNonNull(writerNodeId, "writerNodeId");
        }
    }

    record PendingPublish(String world, String name, UUID operationId, long previousSequence, byte[] payload,
                          String checksum) {
        PendingPublish {
            Objects.requireNonNull(world, "world");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(operationId, "operationId");
            payload = Objects.requireNonNull(payload, "payload").clone();
            Objects.requireNonNull(checksum, "checksum");
        }

        @Override
        public byte[] payload() {
            return this.payload.clone();
        }
    }

    private record PendingCapture(String key, Target target, byte[] payload, Settings settings,
                                  CompletableFuture<Boolean> completion, boolean flush,
                                  long flushWaitBudgetMillis) {
    }

    record ReadinessQueueSnapshot(int queueDepth, long pendingBytes, int inFlightPublishes,
                                  int queuedFlushPublishes, long rejectedPublishes, long coalescedPublishes) {
    }

    static ReadinessQueueSnapshot readinessQueueSnapshot() {
        synchronized (QUEUE_LOCK) {
            return new ReadinessQueueSnapshot(PENDING_CAPTURES.size(), pendingPublishBytes, inFlightPublishes,
                    queuedFlushPublishes, rejectedPublishes, coalescedPublishes);
        }
    }

    record PublishQueueSnapshot(int activeWorkers, int inFlightPublishes, int inFlightFlushPublishes,
                                int queuedFlushPublishes, int inFlightKeys, int pendingCaptures) {
    }

    record Target(String world, String name, Path file, boolean levelData, boolean fallbackAllowed,
                  PayloadValidator validator) {
        Target {
            Objects.requireNonNull(world, "world");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(file, "file");
            if (validator == null) {
                validator = NO_VALIDATION;
            }
        }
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
                    int maxPendingPublishes, int maxPendingBytes, int publishThreads, boolean savedDataEnabled,
                    Set<String> savedDataGlobalAllowlist, Set<String> savedDataDimensionAllowlist) {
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
            if (publishThreads < MIN_PUBLISH_THREADS || publishThreads > MAX_PUBLISH_THREADS) {
                throw new IllegalArgumentException("loom.world-data-publish-threads must be "
                        + MIN_PUBLISH_THREADS + ".." + MAX_PUBLISH_THREADS);
            }
            savedDataGlobalAllowlist = Set.copyOf(Objects.requireNonNull(savedDataGlobalAllowlist,
                    "savedDataGlobalAllowlist"));
            savedDataDimensionAllowlist = Set.copyOf(Objects.requireNonNull(savedDataDimensionAllowlist,
                    "savedDataDimensionAllowlist"));
        }

        Settings(String sidecarAddress, String nodeId, String world, Duration leaseDuration, Duration timeout,
                 boolean restoreFallback) {
            this(sidecarAddress, nodeId, world, leaseDuration, timeout, restoreFallback,
                    Duration.ofMillis(2000), Duration.ofMillis(2000), 64, 64 * 1024 * 1024,
                    DEFAULT_PUBLISH_THREADS, false, DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST,
                    DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST);
        }

        Settings(String sidecarAddress, String nodeId, String world, Duration leaseDuration, Duration timeout,
                 boolean restoreFallback, Duration renewalInterval, Duration renewalMargin,
                 int maxPendingPublishes, int maxPendingBytes) {
            this(sidecarAddress, nodeId, world, leaseDuration, timeout, restoreFallback, renewalInterval,
                    renewalMargin, maxPendingPublishes, maxPendingBytes, DEFAULT_PUBLISH_THREADS, false,
                    DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST, DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST);
        }

        Settings withWorld(String newWorld) {
            return new Settings(sidecarAddress, nodeId, newWorld, leaseDuration, timeout, restoreFallback,
                    renewalInterval, renewalMargin, maxPendingPublishes, maxPendingBytes, publishThreads,
                    savedDataEnabled, savedDataGlobalAllowlist, savedDataDimensionAllowlist);
        }

        static Settings from(ShreddedPaperConfiguration.Loom config) {
            if (config == null) {
                throw new IllegalArgumentException("loom configuration is missing");
            }
            final Set<String> global = new LinkedHashSet<>(DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST);
            final Set<String> dimension = new LinkedHashSet<>(DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST);
            if (config.worldDataSaveddataExtraAllowlist != null) {
                for (String entry : config.worldDataSaveddataExtraAllowlist) {
                    if (entry == null) {
                        throw new IllegalArgumentException("loom.world-data-saveddata-extra-allowlist contains null");
                    }
                    final int separator = entry.indexOf(':');
                    if (separator <= 0) {
                        throw new IllegalArgumentException("Invalid saveddata extra allowlist entry: " + entry);
                    }
                    final String scope = entry.substring(0, separator);
                    final String id = entry.substring(separator + 1);
                    if (id == null || !SAVED_DATA_ID.matcher(id).matches()) {
                        throw new IllegalArgumentException("Invalid saveddata allowlist id: " + entry);
                    }
                    // Validate path segments eagerly so invalid configured ids fail at startup.
                    savedDataFileSuffix(id);
                    if ("global".equals(scope)) {
                        global.add(id);
                    } else if ("dimension".equals(scope)) {
                        dimension.add(id);
                    } else {
                        throw new IllegalArgumentException("Saveddata extra allowlist scope must be global or dimension: " + entry);
                    }
                }
            }
            return new Settings(config.sidecarAddress, config.nodeId, config.worldDataWorld,
                    Duration.ofMillis(config.leaseDurationMillis), Duration.ofMillis(config.rpcTimeoutMillis),
                    config.worldDataRestoreFallbackEnabled, Duration.ofMillis(config.renewalIntervalMillis),
                    Duration.ofMillis(config.renewalMarginMillis), config.worldDataMaxPendingPublishes,
                    config.worldDataMaxPendingBytes, config.worldDataPublishThreads,
                    config.worldDataSaveddataEnabled, global, dimension);
        }
    }
}
