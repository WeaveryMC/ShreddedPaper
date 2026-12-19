package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.Level;
import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Fixed-delay, per-Region snapshot scheduling for the isolated WorldStore probe. */
public final class LoomWorldStoreAutoSave implements AutoCloseable {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final Pattern REGION_ENTRY = Pattern.compile("\\s*(-?\\d+)\\s*,\\s*(-?\\d+)\\s*");
    private static final Comparator<RegionId> REGION_ORDER = Comparator.comparing(RegionId::world)
            .thenComparingInt(RegionId::x).thenComparingInt(RegionId::z);
    private static volatile LoomWorldStoreAutoSave instance;

    private final ScheduledExecutorService scheduler;
    private final long intervalMillis;
    private final List<RegionTask> tasks = new ArrayList<>();
    private volatile boolean admissionsStopped;
    private volatile boolean paused;
    private volatile boolean closed;

    /** Starts scheduling only after startup recovery and the initial world save have finished. */
    public static synchronized void startAfterLevels(MinecraftServer server, ShreddedPaperConfiguration.Loom config,
                                                     Map<RegionId, ServerLevel> startupTargets) {
        if (instance != null) {
            throw new IllegalStateException("Loom Region auto-save is already initialized");
        }
        if (config.worldStoreEnabled) {
            // Online saves are committed per chunk by LoomWorldStoreOnline; full-Region snapshots
            // remain the isolated probe's mechanism.
            return;
        }
        Set<RegionPos> centers = configuredRegions(config);
        if (centers.isEmpty()) {
            return;
        }
        Map<RegionId, ServerLevel> targets = resolveTargets(server.getAllLevels(), centers, "Region auto-save");
        if (!config.worldStoreAutoRestoreRegions.isEmpty()) {
            // POSTWORLD plugins may add levels after recovery. A matching name alone does not
            // prove that a replacement ServerLevel passed the startup check.
            for (var entry : targets.entrySet()) {
                RegionId id = entry.getKey();
                if (startupTargets.get(id) != entry.getValue()) {
                    server.abnormalExit = true;
                    LOGGER.error("LOOM_WORLDSTORE_STARTUP_FAILED world={} region={},{} error=unchecked auto-save target",
                            id.world(), id.x(), id.z());
                    throw new IllegalStateException("auto-save target was not checked by startup recovery: " + id);
                }
            }
        }
        LoomWorldStoreAutoSave autoSave = new LoomWorldStoreAutoSave(config.worldStoreAutoSaveIntervalMillis);
        targets.forEach((id, level) -> autoSave.tasks.add(autoSave.new RegionTask(level, new RegionPos(id.x(), id.z()), id)));
        instance = autoSave;
        instance.start();
        LOGGER.info("Loom Region auto-save enabled for {} dimension-specific Regions with a {} ms fixed delay",
                targets.size(), config.worldStoreAutoSaveIntervalMillis);
    }

    static Set<RegionPos> configuredRegions(ShreddedPaperConfiguration.Loom config) {
        long interval = config.worldStoreAutoSaveIntervalMillis;
        Set<String> configured = config.worldStoreAutoSaveRegions;
        if (interval < 0L) {
            throw new IllegalArgumentException("loom.world-store-auto-save-interval-millis cannot be negative");
        }
        if (interval == 0L || configured == null || configured.isEmpty()) {
            return Set.of();
        }
        if (interval < 100L) {
            throw new IllegalArgumentException("loom.world-store-auto-save-interval-millis must be at least 100");
        }
        requireIsolatedProbe(config, "Region auto-save");
        return parseRegions(configured);
    }

    static void requireIsolatedProbe(ShreddedPaperConfiguration.Loom config, String action) {
        if (!config.worldStoreProbeEnabled || config.enabled || config.tickProbeEnabled
                || config.checkpointProbeEnabled || config.migrationProbeEnabled) {
            throw new IllegalArgumentException(action + " requires the isolated WorldStore probe configuration");
        }
        if (RegionPos.REGION_SIZE != 8 || RegionPos.REGION_SHIFT != 3) {
            throw new IllegalArgumentException(action + " requires an 8x8 Region");
        }
    }

    static Map<RegionId, ServerLevel> resolveTargets(Iterable<ServerLevel> levels, Set<RegionPos> centers, String action) {
        Map<RegionId, ServerLevel> targets = new TreeMap<>(REGION_ORDER);
        for (ServerLevel level : levels) {
            if (!level.players().isEmpty()) {
                throw new IllegalStateException(action + " requires no online players");
            }
            String world = WorldUtil.getWorldName(level);
            for (RegionPos center : centers) {
                RegionId id = new RegionId(world, center.x, center.z);
                if (targets.putIfAbsent(id, level) != null) {
                    throw new IllegalStateException("duplicate " + action + " target " + id);
                }
            }
        }
        if (targets.isEmpty()) {
            throw new IllegalStateException(action + " found no loaded ServerLevel targets");
        }
        return Collections.unmodifiableMap(targets);
    }

    public static LoomWorldStoreAutoSave get() {
        return instance;
    }

    private LoomWorldStoreAutoSave(long intervalMillis) {
        this.intervalMillis = intervalMillis;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "LoomRegionAutoSave-scheduler");
            thread.setDaemon(true);
            return thread;
        });
    }

    private void start() {
        for (RegionTask task : this.tasks) {
            task.schedule(this.intervalMillis);
        }
    }

    /** Pauses this disposable probe at a deterministic boundary and waits for admitted work. */
    public synchronized void pause() {
        if (this.admissionsStopped || this.closed || this.paused) {
            return;
        }
        this.paused = true;
        for (RegionTask task : this.tasks) {
            task.stopAdmissions();
            task.awaitCompletion();
        }
    }

    /** Resumes fixed-delay scheduling only when shutdown has not stopped admissions. */
    public synchronized void resume() {
        if (this.admissionsStopped || this.closed || !this.paused) {
            return;
        }
        this.paused = false;
        for (RegionTask task : this.tasks) {
            task.schedule(this.intervalMillis);
        }
    }

    /** Stops new admissions and cancels delayed starts without cancelling an in-flight capture/RPC. */
    public synchronized void stopAdmissions() {
        if (this.admissionsStopped) {
            return;
        }
        this.admissionsStopped = true;
        for (RegionTask task : this.tasks) {
            task.stopAdmissions();
        }
    }

    /** Waits for every admitted save, including its ticket-release cleanup, before returning. */
    @Override
    public synchronized void close() {
        if (this.closed) {
            return;
        }
        this.stopAdmissions();
        this.scheduler.shutdownNow();
        try {
            for (RegionTask task : this.tasks) {
                task.awaitCompletion();
            }
        } finally {
            this.closed = true;
            if (instance == this) {
                instance = null;
            }
        }
    }

    static Set<RegionPos> parseRegions(Set<String> entries) {
        return parseRegions(entries, "loom.world-store-auto-save-regions");
    }

    static Set<RegionPos> parseRegions(Set<String> entries, String key) {
        if (entries == null) {
            throw new IllegalArgumentException(key + " entries are required");
        }
        Set<RegionPos> regions = new LinkedHashSet<>();
        for (String entry : entries) {
            if (entry == null) {
                throw new IllegalArgumentException(key + " entries must be formatted as 'x,z'");
            }
            Matcher matcher = REGION_ENTRY.matcher(entry);
            if (!matcher.matches()) {
                throw new IllegalArgumentException(key + " entry '" + entry + "' must be formatted as 'x,z'");
            }
            try {
                int x = Integer.parseInt(matcher.group(1));
                int z = Integer.parseInt(matcher.group(2));
                if (!fitsWorld(x) || !fitsWorld(z)) {
                    throw new IllegalArgumentException(key + " entry '" + entry + "' crosses the Minecraft world bounds");
                }
                regions.add(new RegionPos(x, z));
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException(key + " coordinates are outside the integer range: " + entry, exception);
            }
        }
        return Set.copyOf(regions);
    }

    private static boolean fitsWorld(int coordinate) {
        long blocksPerRegion = (long) RegionPos.REGION_SIZE * 16;
        long firstBlock = coordinate * blocksPerRegion;
        return firstBlock >= -Level.MAX_LEVEL_SIZE && firstBlock + blocksPerRegion <= Level.MAX_LEVEL_SIZE;
    }

    private final class RegionTask {
        private final ServerLevel level;
        private final RegionPos center;
        private final RegionId id;
        private long previousSequence;
        private UUID operationId;
        /** Non-null only after admission registered this operation; retries must not read latest again. */
        private Long operationPreviousSequence;
        private ScheduledFuture<?> scheduled;
        private CompletableFuture<Void> completion;
        private boolean running;

        private RegionTask(ServerLevel level, RegionPos center, RegionId id) {
            this.level = level;
            this.center = center;
            this.id = id;
        }

        private synchronized void schedule(long delayMillis) {
            if (LoomWorldStoreAutoSave.this.admissionsStopped || LoomWorldStoreAutoSave.this.paused
                    || LoomWorldStoreAutoSave.this.closed || this.running) {
                return;
            }
            this.scheduled = LoomWorldStoreAutoSave.this.scheduler.schedule(
                    this::run, delayMillis, TimeUnit.MILLISECONDS);
        }

        private synchronized void stopAdmissions() {
            if (this.scheduled != null) {
                this.scheduled.cancel(false);
                this.scheduled = null;
            }
        }

        private void run() {
            synchronized (this) {
                if (LoomWorldStoreAutoSave.this.admissionsStopped || LoomWorldStoreAutoSave.this.paused
                    || LoomWorldStoreAutoSave.this.closed || this.running) {
                    return;
                }
                this.scheduled = null;
                this.running = true;
                this.completion = new CompletableFuture<>();
                if (this.operationId == null) {
                    this.operationId = UUID.randomUUID();
                }
            }
            final UUID admittedOperation;
            final Long admittedPreviousSequence;
            synchronized (this) {
                admittedOperation = this.operationId;
                admittedPreviousSequence = this.operationPreviousSequence;
            }
            CompletableFuture<LoomWorldStoreRegion.SaveResult> save = admittedPreviousSequence == null
                    ? LoomWorldStoreRegion.saveAdmitted(this.level, this.center, admittedOperation)
                    : LoomWorldStoreRegion.save(this.level, this.center, admittedOperation, admittedPreviousSequence);
            save.whenComplete((saved, failure) -> this.finish(admittedOperation, saved, failure));
        }

        private void finish(UUID completedOperation, LoomWorldStoreRegion.SaveResult saved, Throwable failure) {
            synchronized (this) {
                if (failure == null) {
                    if (saved == null || !this.id.equals(saved.region())
                            || !completedOperation.equals(saved.operationId())
                            || saved.sequence() <= this.previousSequence) {
                        failure = new IllegalStateException("Region auto-save received a mismatched snapshot result");
                    } else {
                        this.previousSequence = saved.sequence();
                        this.operationId = null;
                        this.operationPreviousSequence = null;
                        LOGGER.info(saved.commandString());
                    }
                }
                if (failure != null) {
                    if (this.operationPreviousSequence == null) {
                        this.operationPreviousSequence = LoomWorldStoreRegion.operationPreviousSequence(
                                this.id, completedOperation);
                    }
                    // Once admitted, retain the operation ID and its immutable previous sequence. The
                    // next delay bypasses latest-snapshot admission and retries the exact capture.
                    long retryPrevious = this.operationPreviousSequence == null
                            ? this.previousSequence : this.operationPreviousSequence;
                    LOGGER.warn("LOOM_WORLDSTORE_AUTO_SAVE_FAILED world={} region={},{} operation={} "
                                    + "previousSequence={} retrying=true",
                            this.id.world(), this.id.x(), this.id.z(), completedOperation, retryPrevious, failure);
                }
                this.running = false;
                if (this.completion != null) {
                    this.completion.complete(null);
                    this.completion = null;
                }
                try {
                    this.schedule(LoomWorldStoreAutoSave.this.intervalMillis);
                } catch (RuntimeException schedulingFailure) {
                    if (!LoomWorldStoreAutoSave.this.admissionsStopped && !LoomWorldStoreAutoSave.this.closed) {
                        LOGGER.error("cannot schedule the next Loom Region auto-save for " + this.id, schedulingFailure);
                    }
                }
            }
        }

        private void awaitCompletion() {
            CompletableFuture<Void> active;
            synchronized (this) {
                active = this.completion;
            }
            if (active != null) {
                try {
                    active.join();
                } catch (CancellationException exception) {
                    throw new IllegalStateException("Region auto-save completion was cancelled for " + this.id, exception);
                }
            }
        }
    }
}
