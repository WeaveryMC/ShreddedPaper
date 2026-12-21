package io.multipaper.shreddedpaper.threading;

import ca.spottedleaf.moonrise.common.util.TickThread;
import com.mojang.logging.LogUtils;
import org.slf4j.Logger;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ShreddedPaperTickThread extends TickThread {

    private static final Logger LOGGER = LogUtils.getClassLogger();

    public static final int THREAD_COUNT;

    private static final AtomicInteger ID_GENERATOR = new AtomicInteger();

    private static final ExecutorService executor;

    static {
        int threadCount = ShreddedPaperConfiguration.get().multithreading.threadCount;

        if (threadCount <= 0) {
            threadCount = Math.max(Runtime.getRuntime().availableProcessors() - 1, 1);
        }

        THREAD_COUNT = threadCount;

        executor = Executors.newFixedThreadPool(THREAD_COUNT, r -> new ShreddedPaperTickThread(r, "ShreddedPaperTickThread-%d"));

        LOGGER.info("Using {} threads", THREAD_COUNT);
    }

    public ShreddedPaperTickThread(Runnable run, String name) {
        super(run, String.format(name, ID_GENERATOR.incrementAndGet()));
    }

    public static boolean isShreddedPaperTickThread() {
        // Use this method to check if it's a shreddedpaper tick thread, to ensure future potential support for VirtualThreads
        return Thread.currentThread() instanceof ShreddedPaperTickThread;
    }

    public static ExecutorService getExecutor() {
        return executor;
    }

    public static void stopServer() {
        // Stop Region work first, but keep Loom leases and authorizers alive for the server's final
        // save. closeLoom() is called only after MoonriseRegionFileIO.flush() has completed.
        io.multipaper.shreddedpaper.loom.LoomRegionRuntime runtime = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();
        if (runtime != null) {
            runtime.stopAdmissions();
        }
        io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave autoSave =
                io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave.get();
        if (autoSave != null) {
            // Wait before stopping the tick executor: an admitted capture releases its chunk
            // tickets on that executor, and no new snapshot may follow the server's final save.
            try {
                autoSave.close();
            } catch (Throwable throwable) {
                LOGGER.warn("Failed to finish Loom Region auto-save during shutdown", throwable);
            }
        }
        executor.shutdown();
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
            LOGGER.warn("Interrupted while stopping ShreddedPaper tick threads", exception);
        }
        if (!executor.isTerminated()) {
            LOGGER.warn("Failed to stop tick threads after 5 seconds. Terminating...");
            executor.shutdownNow();
        }
    }

    /** Called by MinecraftServer after the final save and Moonrise RegionFile I/O flush. */
    public static void closeLoom() {
        Throwable failure = null;
        try {
            io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave autoSave =
                    io.multipaper.shreddedpaper.loom.LoomWorldStoreAutoSave.get();
            if (autoSave != null) {
                autoSave.close();
            }
        } catch (Throwable throwable) {
            failure = throwable;
        }
        try {
            io.multipaper.shreddedpaper.loom.LoomWorldData.shutdown();
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        try {
            io.multipaper.shreddedpaper.loom.LoomPlayerSession.closeRuntime();
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        try {
            io.multipaper.shreddedpaper.loom.LoomPlayerDataReplication.closeRuntime();
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        io.multipaper.shreddedpaper.loom.LoomRegionRuntime runtime = io.multipaper.shreddedpaper.loom.LoomRegionRuntime.get();
        try {
            if (runtime != null) {
                runtime.close();
            }
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        try {
            io.multipaper.shreddedpaper.loom.LoomWorldStoreOnline.close();
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        try {
            io.multipaper.shreddedpaper.loom.LoomMigrationProbe.close();
        } catch (Throwable throwable) {
            if (failure == null) {
                failure = throwable;
            } else {
                failure.addSuppressed(throwable);
            }
        }
        if (failure != null) {
            // This runs immediately before DedicatedServer exits the JVM. Cleanup failures are
            // visible, but must not prevent the already-completed final save and process exit.
            LOGGER.warn("Loom shutdown cleanup failed", failure);
        }
    }
}
