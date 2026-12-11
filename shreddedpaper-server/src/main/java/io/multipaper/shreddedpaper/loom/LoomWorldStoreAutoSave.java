package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import org.slf4j.Logger;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
    private static volatile LoomWorldStoreAutoSave instance;

    private final ScheduledExecutorService scheduler;
    private final long intervalMillis;
    private final List<RegionTask> tasks = new java.util.ArrayList<>();
    private volatile boolean admissionsStopped;
    private volatile boolean paused;
    private volatile boolean closed;

    /**
     * Initializes auto-save after all ServerLevels have started. Integrations that load configuration
     * earlier should retain it and call {@link #startAfterLevels(ShreddedPaperConfiguration.Loom)}.
     */
    public static synchronized void initialize(ShreddedPaperConfiguration.Loom config) {
        if (config == null) {
            throw new IllegalArgumentException("Loom configuration is required");
        }
        if (instance != null) {
            throw new IllegalStateException("Loom Region auto-save is already initialized");
        }
        long interval = config.worldStoreAutoSaveIntervalMillis;
        Set<String> configured = config.worldStoreAutoSaveRegions;
        if (interval < 0L) {
            throw new IllegalArgumentException("loom.world-store-auto-save-interval-millis cannot be negative");
        }
        // Zero interval or an empty Region set explicitly disables the isolated auto-save probe.
        if (interval == 0L || configured == null || configured.isEmpty()) {
            return;
        }
        if (interval < 100L) {
            throw new IllegalArgumentException("loom.world-store-auto-save-interval-millis must be at least 100");
        }
        if (!config.worldStoreProbeEnabled || config.enabled || config.tickProbeEnabled
                || config.checkpointProbeEnabled || config.migrationProbeEnabled) {
            throw new IllegalArgumentException("Region auto-save requires the isolated WorldStore probe configuration");
        }
        if (RegionPos.REGION_SIZE != 8 || RegionPos.REGION_SHIFT != 3) {
            throw new IllegalArgumentException("Region auto-save requires an 8x8 Region");
        }

        Set<RegionPos> centers = parseRegions(configured);
        MinecraftServer server = MinecraftServer.getServer();
        if (server == null) {
            throw new IllegalStateException("Region auto-save requires the initialized Minecraft server");
        }
        LoomWorldStoreAutoSave autoSave = new LoomWorldStoreAutoSave(interval);
        Map<RegionId, RegionTask> tasks = new LinkedHashMap<>();
        for (ServerLevel level : server.getAllLevels()) {
            if (!level.players().isEmpty()) {
                throw new IllegalStateException("Region auto-save requires no online players");
            }
            // The configured center applies to every dimension, but each dimension gets independent
            // operation IDs, previous sequences, scheduling state and exact captured payloads.
            String world = WorldUtil.getWorldName(level);
            for (RegionPos center : centers) {
                RegionId id = new RegionId(world, center.x, center.z);
                RegionTask previous = tasks.putIfAbsent(id, autoSave.new RegionTask(level, center, id));
                if (previous != null) {
                    throw new IllegalStateException("duplicate Region auto-save target " + id);
                }
            }
        }
        if (tasks.isEmpty()) {
            throw new IllegalStateException("Region auto-save found no loaded ServerLevel targets");
        }
        autoSave.tasks.addAll(tasks.values());
        instance = autoSave;
        instance.start();
        LOGGER.info("Loom Region auto-save enabled for {} dimension-specific Regions with a {} ms fixed delay",
                tasks.size(), interval);
    }

    /** Explicit post-level-start entry for integrations that load configuration earlier. */
    public static synchronized void startAfterLevels(ShreddedPaperConfiguration.Loom config) {
        initialize(config);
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
        if (entries == null) {
            throw new IllegalArgumentException("Region auto-save entries are required");
        }
        Set<RegionPos> regions = new LinkedHashSet<>();
        for (String entry : entries) {
            if (entry == null) {
                throw new IllegalArgumentException("loom.world-store-auto-save-regions entries must be formatted as 'x,z'");
            }
            Matcher matcher = REGION_ENTRY.matcher(entry);
            if (!matcher.matches()) {
                throw new IllegalArgumentException("Region auto-save entry '" + entry + "' must be formatted as 'x,z'");
            }
            try {
                regions.add(new RegionPos(Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2))));
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("Region auto-save coordinates are outside the integer range: " + entry,
                        exception);
            }
        }
        return Set.copyOf(regions);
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
