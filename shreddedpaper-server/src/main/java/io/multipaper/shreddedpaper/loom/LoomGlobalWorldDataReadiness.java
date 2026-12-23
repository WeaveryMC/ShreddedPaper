package io.multipaper.shreddedpaper.loom;

import com.google.gson.Gson;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.Lease;

import java.io.InputStream;
import java.security.CodeSource;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.jar.Manifest;

/**
 * Read-only PR A global WorldData/SavedData readiness projection.
 *
 * <p>This class only observes existing LoomWorldData/LeaseKeeper state. It never publishes,
 * restores, acquires/renews leases, flushes SavedData or mutates world files. This is the
 * runtime side of the loopback GlobalWorldDataReadiness interface; the schema and frozen
 * fields are documented in the W8 PR A readiness plan.</p>
 */
public final class LoomGlobalWorldDataReadiness {
    public static final String SCHEMA = "loom.pr-a.global-world-data-readiness/v1";
    public static final String SOURCE = "shreddedpaper-runtime";
    public static final long LAST_SUCCESS_MAX_AGE_MS = 30_000L;
    public static final long OBSERVED_MAX_AGE_MS = 2_000L;
    private static final String INSTANCE_ID = UUID.randomUUID().toString();
    private static final Gson GSON = new Gson();
    private static final Object LOCK = new Object();
    private static final Set<String> REDIRTY_TARGETS = new LinkedHashSet<>();
    private static final Set<String> UNCONFIRMED_TARGETS = new LinkedHashSet<>();

    private static volatile StartupState startupState = StartupState.RESTORING;
    private static volatile int startupAttempts;
    private static volatile String startupError = "";
    private static volatile long lastSuccessMs;
    private static volatile String lastError = "";
    private static volatile String runtimeCommitOverride;
    private static volatile Lease leaseOverride;
    private static volatile long leaseLostOverride;

    private LoomGlobalWorldDataReadiness() {
    }

    public enum StartupState {
        RESTORING,
        READY,
        STARTUP_FAILED
    }

    static void markStartupRestoring() {
        synchronized (LOCK) {
            if (startupState != StartupState.RESTORING) {
                startupAttempts++;
            }
            startupState = StartupState.RESTORING;
            startupError = "";
            // A same-JVM reinitialization must not retain the previous startup's
            // confirmed save time or failure sets (process restart resets statics,
            // but tests/tools may re-enter startup in one JVM).
            lastSuccessMs = 0L;
            lastError = "";
            REDIRTY_TARGETS.clear();
            UNCONFIRMED_TARGETS.clear();
        }
    }

    static void markStartupReady() {
        synchronized (LOCK) {
            startupState = StartupState.READY;
            startupError = "";
        }
    }

    static void markStartupFailed(String error) {
        synchronized (LOCK) {
            startupState = StartupState.STARTUP_FAILED;
            startupError = sanitize(error);
        }
    }

    static void recordPublishSuccess(String world, String name) {
        recordPublishConfirmed(world, name, true);
    }

    // newCommit=true only after a durable new commit (or a confirmed pending
    // commit resolution). An already-current skip confirms state but does not
    // advance last_success; last_success is strictly the last confirmed save.
    static void recordPublishConfirmed(String world, String name, boolean newCommit) {
        final String key = targetKey(world, name);
        synchronized (LOCK) {
            REDIRTY_TARGETS.remove(key);
            UNCONFIRMED_TARGETS.remove(key);
            if (newCommit) {
                lastSuccessMs = System.currentTimeMillis();
            }
            // last_error is a global observation. A success on one target must not erase the
            // error of another target that is still redirty/unconfirmed (which previously left
            // PR A ready=false with an empty last_error). Clear it only when all failures clear.
            if (REDIRTY_TARGETS.isEmpty() && UNCONFIRMED_TARGETS.isEmpty()) {
                lastError = "";
            }
        }
    }

    static void recordPublishFailure(String world, String name, boolean unconfirmed, String error) {
        final String key = targetKey(world, name);
        synchronized (LOCK) {
            if (unconfirmed) {
                UNCONFIRMED_TARGETS.add(key);
            } else {
                REDIRTY_TARGETS.add(key);
            }
            lastError = sanitize(error);
        }
    }

    static void recordQueueRejected(String world, String name, String reason) {
        recordPublishFailure(world, name, false, reason);
    }

    private static String targetKey(String world, String name) {
        return (world == null ? "" : world) + "\u0000" + (name == null ? "" : name);
    }

    private static String sanitize(String value) {
        if (value == null || value.isBlank()) {
            return "";
        }
        String cleaned = value.replace('\n', ' ').replace('\r', ' ').trim();
        if (cleaned.length() > 240) {
            cleaned = cleaned.substring(0, 240);
        }
        return cleaned;
    }

    static void resetForTests() {
        synchronized (LOCK) {
            startupState = StartupState.RESTORING;
            startupAttempts = 0;
            startupError = "";
            lastSuccessMs = 0L;
            lastError = "";
            REDIRTY_TARGETS.clear();
            UNCONFIRMED_TARGETS.clear();
            runtimeCommitOverride = null;
            leaseOverride = null;
            leaseLostOverride = 0L;
        }
    }

    static void setRuntimeCommitForTests(String commit) {
        runtimeCommitOverride = commit;
    }

    static void setLeaseForTests(Lease lease, long lostCount) {
        leaseOverride = lease;
        leaseLostOverride = lostCount;
    }

    static void clearLeaseForTests() {
        leaseOverride = null;
        leaseLostOverride = 0L;
    }

    static String snapshotJson(ShreddedPaperConfiguration.Loom config) {
        return GSON.toJson(snapshot(config));
    }

    static Map<String, Object> snapshot(ShreddedPaperConfiguration.Loom config) {
        final Instant now = Instant.now();
        final String world = config == null || config.worldDataWorld == null ? "" : config.worldDataWorld;
        Lease lease = leaseOverride;
        long lost = leaseLostOverride;
        if (lease == null && config != null) {
            lease = LoomWorldData.readinessLease(world);
            lost = LoomWorldData.readinessLeaseLostCount(world);
        }
        return snapshotMap(config, lease, lost, now);
    }

    static Map<String, Object> snapshotMap(ShreddedPaperConfiguration.Loom config, Lease lease, long lost,
                                           Instant now) {
        final String world = config == null || config.worldDataWorld == null ? "" : config.worldDataWorld;
        final String node = config == null || config.nodeId == null ? "" : config.nodeId;
        final boolean enabled = config != null && config.worldDataEnabled;
        final boolean saveddata = enabled && config.worldDataSaveddataEnabled;
        final boolean fallback = config != null && config.worldDataRestoreFallbackEnabled;
        final int threads = config == null ? 0 : config.worldDataPublishThreads;
        final boolean strict = enabled && !fallback;
        final boolean requireSavedData = saveddata && !fallback;
        final boolean checkWorldData = enabled;
        final boolean parallelPublish = threads >= 1;
        final boolean batchPublish = threads > 1;
        final boolean leaseFastPath = true;
        final boolean startupRetry = true;
        final boolean configOk = enabled && saveddata && strict && requireSavedData && checkWorldData
                && parallelPublish && batchPublish && leaseFastPath && startupRetry;
        final long nowMs = now.toEpochMilli();
        final int pending = LoomWorldData.readinessPendingCount();
        final int redirty;
        final int unconfirmed;
        final String runtimeCommit = runtimeCommit();
        final StartupState startup;
        final String startupFailure;
        final long lastSuccess;
        final String failure;
        synchronized (LOCK) {
            redirty = REDIRTY_TARGETS.size();
            unconfirmed = UNCONFIRMED_TARGETS.size();
            startup = startupState;
            startupFailure = startupError;
            lastSuccess = lastSuccessMs;
            failure = lastError;
            final boolean leaseOk = lease != null && lease.epoch() > 0
                    && node.equals(lease.owner()) && lease.state() == Lease.State.LEADER
                    && lease.expiresAt().isAfter(now.plusMillis(Math.max(0, config == null ? 0 : config.renewalMarginMillis)));
            final boolean lastSuccessOk = lastSuccess > 0
                    && lastSuccess <= nowMs + OBSERVED_MAX_AGE_MS
                    && nowMs - lastSuccess <= LAST_SUCCESS_MAX_AGE_MS;
            final boolean commitOk = runtimeCommit.matches("[0-9a-f]{40}");
            final boolean ready = configOk && startup == StartupState.READY && pending == 0 && redirty == 0
                    && unconfirmed == 0 && leaseOk && lastSuccessOk && commitOk
                    && startupFailure.isEmpty() && !world.isEmpty() && !node.isEmpty();
            final Map<String, Object> configMap = new LinkedHashMap<>();
            configMap.put("world_data_enabled", enabled);
            configMap.put("saveddata_enabled", config != null && config.worldDataSaveddataEnabled);
            configMap.put("restore_fallback_enabled", fallback);
            configMap.put("world_data_world", world);
            configMap.put("node_id", node);
            configMap.put("publish_threads", threads);
            configMap.put("max_pending_publishes", config == null ? 0 : config.worldDataMaxPendingPublishes);
            configMap.put("max_pending_bytes", config == null ? 0 : config.worldDataMaxPendingBytes);
            configMap.put("lease_duration_ms", config == null ? 0 : config.leaseDurationMillis);
            configMap.put("renewal_interval_ms", config == null ? 0 : config.renewalIntervalMillis);
            configMap.put("renewal_margin_ms", config == null ? 0 : config.renewalMarginMillis);
            configMap.put("startup_retry_enabled", startupRetry);
            configMap.put("startup_retry_max_attempts", 3);
            final Map<String, Object> compat = new LinkedHashMap<>();
            compat.put("saveddata_enabled", saveddata);
            compat.put("strict", strict);
            compat.put("require_saved_data", requireSavedData);
            compat.put("check_world_data", checkWorldData);
            compat.put("parallel_publish", parallelPublish);
            compat.put("batch_publish", batchPublish);
            compat.put("lease_fast_path", leaseFastPath);
            compat.put("startup_retry", startupRetry);
            final LoomWorldData.ReadinessQueueSnapshot queue = LoomWorldData.readinessQueueSnapshot();
            final Map<String, Object> out = new LinkedHashMap<>();
            out.put("schema", SCHEMA);
            out.put("source", SOURCE);
            out.put("instance_id", INSTANCE_ID);
            out.put("pid", ProcessHandle.current().pid());
            out.put("runtime_commit", runtimeCommit);
            out.put("world", world);
            out.put("node_id", node);
            out.put("observed_at_ms", nowMs);
            out.put("ready", ready);
            out.put("config_ok", configOk);
            out.put("startup_state", startup.name());
            out.put("startup_attempts", startupAttempts);
            out.put("startup_error", startupFailure);
            out.put("owner_node", lease == null ? "" : lease.owner());
            out.put("owner_epoch", lease == null ? 0L : lease.epoch());
            out.put("lease_term", lease == null ? 0L : lease.epoch());
            out.put("lease_epoch", lease == null ? 0L : lease.epoch());
            out.put("lease_sequence", lease == null ? 0L : lease.sequence());
            out.put("lease_state", lease == null ? "NONE" : lease.state().name());
            out.put("lease_expires_at_ms", lease == null ? 0L : lease.expiresAt().toEpochMilli());
            out.put("lease_lost_count", lost);
            out.put("pending", pending);
            out.put("redirty", redirty);
            out.put("unconfirmed", unconfirmed);
            out.put("queue_depth", queue.queueDepth());
            out.put("pending_bytes", queue.pendingBytes());
            out.put("in_flight_publishes", queue.inFlightPublishes());
            out.put("queued_flush_publishes", queue.queuedFlushPublishes());
            out.put("rejected_publishes", queue.rejectedPublishes());
            out.put("coalesced_publishes", queue.coalescedPublishes());
            out.put("last_success_ms", lastSuccess);
            out.put("last_error", failure);
            out.put("config", configMap);
            out.put("compat", compat);
            return out;
        }
    }

    private static String runtimeCommit() {
        final String override = runtimeCommitOverride;
        String resourceCommit = "";
        try (InputStream input = LoomGlobalWorldDataReadiness.class.getClassLoader()
                .getResourceAsStream("META-INF/loom-runtime-commit.txt")) {
            if (input != null) {
                resourceCommit = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).trim();
            }
        } catch (Exception failure) {
            resourceCommit = "";
        }
        String manifestCommit = "";
        try {
            final CodeSource source = LoomGlobalWorldDataReadiness.class.getProtectionDomain().getCodeSource();
            if (source != null && source.getLocation() != null) {
                try (InputStream input = source.getLocation().openStream()) {
                    final Manifest manifest = new Manifest(input);
                    String commit = manifest.getMainAttributes().getValue("Loom-Git-Commit");
                    if (commit == null) commit = manifest.getMainAttributes().getValue("Git-Commit");
                    manifestCommit = commit == null ? "" : commit.trim();
                }
            }
        } catch (Exception failure) {
            manifestCommit = "";
        }
        return resolveRuntimeCommit(override, resourceCommit, manifestCommit);
    }

    // Precedence: test-only override, build-generated resource, then manifest Git-Commit.
    // Only a 40-hex lowercase commit is accepted; env/request values are never consulted.
    static String resolveRuntimeCommit(String override, String resourceCommit, String manifestCommit) {
        for (String candidate : new String[]{override, resourceCommit, manifestCommit}) {
            if (candidate != null && candidate.trim().matches("[0-9a-f]{40}")) {
                return candidate.trim();
            }
        }
        return "";
    }
}
