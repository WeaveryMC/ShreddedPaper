package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWriteFenceTest {
    @BeforeAll
    static void initializeRegionSize() throws Exception {
        // RegionPos computes its shift from the global config on first use. Unit tests do not
        // boot a server, so install a minimal configuration explicitly.
        ShreddedPaperConfiguration config = new ShreddedPaperConfiguration();
        ShreddedPaperConfiguration.Multithreading multithreading = config.new Multithreading();
        multithreading.regionSize = 8;
        config.multithreading = multithreading;
        Field instance = ShreddedPaperConfiguration.class.getDeclaredField("instance");
        instance.setAccessible(true);
        instance.set(null, config);
    }

    @Test
    void positiveEpochCommitWithoutAuthorizerFailsClosed() {
        String world = "missing-authorizer-world";
        int regionX = 11;
        int regionZ = -7;
        int chunkX = regionX << RegionPos.REGION_SHIFT;
        int chunkZ = regionZ << RegionPos.REGION_SHIFT;
        LoomWriteFence.armRegion(world, regionX, regionZ, 5, (writeWorld, cx, cz, epoch) -> { });
        assertTrue(LoomWriteFence.hasAuthorizer(world, regionX, regionZ));
        // Model the state the old closeRegion() could expose: epoch still positive, authorizer
        // already gone.
        LoomWriteFence.unregisterAuthorizer(world, new RegionPos(regionX, regionZ));

        long failuresBefore = LoomWriteFence.authorizationFailures();
        LoomWriteFence.AuthorizationFailureException failure = assertThrows(
                LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomWriteFence.beginCommit(world, chunkX, chunkZ, 5));
        assertEquals("NO_AUTHORIZER", failure.status());
        assertEquals(failuresBefore + 1, LoomWriteFence.authorizationFailures());
        // The rejected commit must not move the epoch or close the fence.
        assertEquals(5, LoomWriteFence.currentEpoch(world, regionX, regionZ));
        assertFalse(LoomWriteFence.isClosed(world, regionX, regionZ));
        LoomWriteFence.closeRegion(world, regionX, regionZ);
    }

    @Test
    void closeRegionRemovesTheAuthorizerAndClosesTheFenceTogether() {
        String world = "fence-close-world";
        LoomWriteFence.armRegion(world, 3, 4, 8, (writeWorld, cx, cz, epoch) -> { });
        assertTrue(LoomWriteFence.hasAuthorizer(world, 3, 4));

        LoomWriteFence.closeRegion(world, 3, 4);

        assertFalse(LoomWriteFence.hasAuthorizer(world, 3, 4));
        assertTrue(LoomWriteFence.isClosed(world, 3, 4));
        assertEquals(0, LoomWriteFence.currentEpoch(world, 3, 4));
        assertThrows(LoomEpochTable.RegionClosedException.class,
                () -> LoomWriteFence.epochTableForTesting().acquireRead(world, 3, 4, 8));
    }

    @Test
    void closeRegionKeepsTheAuthorizerUntilTheInFlightFenceReleases() throws Exception {
        String world = "fence-close-race-world";
        int regionX = 4;
        int regionZ = -2;
        LoomWriteFence.armRegion(world, regionX, regionZ, 9, (writeWorld, cx, cz, epoch) -> { });
        LoomEpochTable table = LoomWriteFence.epochTableForTesting();
        CountDownLatch readHeld = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.execute(() -> {
                try (LoomEpochTable.ReadFence ignored = table.acquireRead(world, regionX, regionZ, 9)) {
                    readHeld.countDown();
                    try {
                        releaseRead.await();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertTrue(readHeld.await(5, TimeUnit.SECONDS));
            Future<?> closer = executor.submit(() -> LoomWriteFence.closeRegion(world, regionX, regionZ));

            // Give the closer the chance to reach the Region fence. With a non-atomic close it has
            // already removed the authorizer here and is blocked on the epoch write fence, so a
            // commit in this window would take the local-only commit path.
            Thread.sleep(200);
            assertFalse(closer.isDone());
            assertTrue(LoomWriteFence.hasAuthorizer(world, regionX, regionZ));
            assertEquals(9, LoomWriteFence.currentEpoch(world, regionX, regionZ));
            assertFalse(LoomWriteFence.isClosed(world, regionX, regionZ));

            releaseRead.countDown();
            closer.get(5, TimeUnit.SECONDS);
            assertFalse(LoomWriteFence.hasAuthorizer(world, regionX, regionZ));
            assertTrue(LoomWriteFence.isClosed(world, regionX, regionZ));
            assertThrows(LoomEpochTable.RegionClosedException.class,
                    () -> table.acquireRead(world, regionX, regionZ, 9));
        } finally {
            releaseRead.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void clearDoesNotDowngradeArmedRegionFences() {
        String world = "fence-clear-world";
        LoomWriteFence.armRegion(world, 2, 3, 7, (writeWorld, cx, cz, epoch) -> { });

        LoomWriteFence.clear();

        assertTrue(LoomWriteFence.hasAuthorizer(world, 2, 3));
        assertEquals(7, LoomWriteFence.currentEpoch(world, 2, 3));
        assertFalse(LoomWriteFence.isClosed(world, 2, 3));
        LoomWriteFence.closeRegion(world, 2, 3);
    }

    @Test
    void armRegionRejectsBackwardsEpochWithoutReplacingTheAuthorizer() {
        String world = "fence-backwards-world";
        AtomicBoolean installed = new AtomicBoolean();
        LoomWriteFence.armRegion(world, 0, 0, 5, (writeWorld, cx, cz, epoch) -> { });

        assertThrows(IllegalArgumentException.class,
                () -> LoomWriteFence.armRegion(world, 0, 0, 4, (writeWorld, cx, cz, epoch) -> installed.set(true)));

        assertFalse(installed.get());
        assertTrue(LoomWriteFence.hasAuthorizer(world, 0, 0));
        assertEquals(5, LoomWriteFence.currentEpoch(world, 0, 0));
        LoomWriteFence.closeRegion(world, 0, 0);
    }
}
