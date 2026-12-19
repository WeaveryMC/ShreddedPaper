package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import org.slf4j.Logger;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/** One startup barrier for the isolated full-Region recovery probe. */
public final class LoomWorldStoreAutoRestore {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final String REGIONS_KEY = "loom.world-store-auto-restore-regions";

    private LoomWorldStoreAutoRestore() {
    }

    /** Called after initial levels are loaded, before POSTWORLD plugins, connections and ticking. */
    public static Map<RegionId, ServerLevel> startAfterLevels(MinecraftServer server,
                                                              ShreddedPaperConfiguration.Loom config) {
        if (config.worldStoreEnabled) {
            LoomWorldStoreOnline.startAfterLevels(server, config);
            return Map.of();
        }
        RegionId current = null;
        try {
            Set<RegionPos> centers = configuredRegions(config);
            if (centers.isEmpty()) {
                return Map.of();
            }
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.worldStoreAutoRestoreTimeoutMillis);
            Map<RegionId, ServerLevel> targets = LoomWorldStoreAutoSave.resolveTargets(
                    server.getAllLevels(), centers, "Region startup recovery");
            for (var entry : targets.entrySet()) {
                current = entry.getKey();
                requireBudget(deadline);
                // The Region task owns its deadline and cleanup. Timing out the future here would
                // let the server shut down its executors while admitted writes were still running.
                String result = LoomWorldStoreRegion.restoreOnStartup(entry.getValue(),
                        new RegionPos(current.x(), current.z()), deadline).join();
                requireBudget(deadline);
                LOGGER.info("{}", result);
            }
            LOGGER.info("LOOM_WORLDSTORE_STARTUP_COMPLETE targets={}", targets.size());
            return targets;
        } catch (RuntimeException failure) {
            server.abnormalExit = true;
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                    ? failure.getCause() : failure;
            if (current == null) {
                LOGGER.error("LOOM_WORLDSTORE_STARTUP_FAILED error={}", cause.toString(), cause);
            } else {
                LOGGER.error("LOOM_WORLDSTORE_STARTUP_FAILED world={} region={},{} error={}",
                        current.world(), current.x(), current.z(), cause.toString(), cause);
            }
            throw failure;
        }
    }

    static Set<RegionPos> configuredRegions(ShreddedPaperConfiguration.Loom config) {
        Set<String> regions = config.worldStoreAutoRestoreRegions;
        if (regions != null && regions.isEmpty()) {
            return Set.of();
        }
        LoomWorldStoreAutoSave.requireIsolatedProbe(config, "Region startup recovery");
        if (config.worldStoreAutoRestoreTimeoutMillis <= 0) {
            throw new IllegalArgumentException("loom.world-store-auto-restore-timeout-millis must be positive");
        }
        Set<RegionPos> centers = LoomWorldStoreAutoSave.parseRegions(regions, REGIONS_KEY);
        if (!centers.containsAll(LoomWorldStoreAutoSave.configuredRegions(config))) {
            throw new IllegalArgumentException("Region startup recovery must cover every configured auto-save Region");
        }
        return centers;
    }

    private static void requireBudget(long deadline) {
        if (deadline - System.nanoTime() <= 0) {
            throw new IllegalStateException("WorldStore startup recovery exceeded its total time budget");
        }
    }
}
