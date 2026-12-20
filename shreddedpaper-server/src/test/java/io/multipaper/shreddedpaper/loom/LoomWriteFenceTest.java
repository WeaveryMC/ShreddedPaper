package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import io.multipaper.shreddedpaper.region.RegionPos;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWriteFenceTest {
    @BeforeAll
    static void initializeRegionSize() throws Exception {
        ensureConfiguration();
    }

    @AfterAll
    static void leaveConfigurationInitialized() throws Exception {
        // Minecraft registry classes initialized later in the same test JVM also read this global
        // configuration. Never leave a null or partially initialized fixture behind.
        ensureConfiguration();
    }

    private static void ensureConfiguration() throws Exception {
        Field instance = ShreddedPaperConfiguration.class.getDeclaredField("instance");
        instance.setAccessible(true);
        ShreddedPaperConfiguration config = (ShreddedPaperConfiguration) instance.get(null);
        if (config == null) {
            config = new ShreddedPaperConfiguration();
            instance.set(null, config);
        }
        if (config.multithreading == null) {
            config.multithreading = config.new Multithreading();
        }
        config.multithreading.regionSize = 8;
        if (config.loom == null) {
            config.loom = config.new Loom();
        }
        if (config.optimizations == null) {
            config.optimizations = config.new Optimizations();
        }
        if (config.optimizations.chunkPacketCaching == null) {
            config.optimizations.chunkPacketCaching = config.optimizations.new ChunkPacketCaching();
        }
    }

    @Test
    void snapshotDisarmRestoresOnlyTheOwnedOpenUnfencedState() {
        String world = "snapshot-disarm-world";
        int regionX = 19;
        int regionZ = 23;
        LoomWriteFence.CommitAuthorizer owner = (writeWorld, cx, cz, epoch) -> { };
        LoomWriteFence.CommitAuthorizer other = (writeWorld, cx, cz, epoch) -> { };
        LoomWriteFence.armRegion(world, regionX, regionZ, 4, owner);

        assertFalse(LoomWriteFence.disarmSharedRegionIfCurrent(world, regionX, regionZ, 3, owner));
        assertFalse(LoomWriteFence.disarmSharedRegionIfCurrent(world, regionX, regionZ, 4, other));
        assertTrue(LoomWriteFence.hasSharedAuthorizer(world, regionX, regionZ, owner));
        assertTrue(LoomWriteFence.disarmSharedRegionIfCurrent(world, regionX, regionZ, 4, owner));
        assertEquals(0L, LoomWriteFence.currentEpoch(world, regionX, regionZ));
        assertFalse(LoomWriteFence.isClosed(world, regionX, regionZ));
        assertFalse(LoomWriteFence.hasAuthorizer(world, regionX, regionZ));
        try (LoomEpochTable.ReadFence ignored = LoomWriteFence.epochTableForTesting()
                .acquireRead(world, regionX, regionZ, 0L)) {
            // Ordinary epoch-0 writes are open again after the snapshot operation.
        }
        assertThrows(LoomEpochTable.StaleWriteException.class, () -> LoomWriteFence.epochTableForTesting()
                .acquireRead(world, regionX, regionZ, 4L));
        LoomWriteFence.closeRegion(world, regionX, regionZ);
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
        LoomWriteFence.unregisterAuthorizerForTesting(world, regionX, regionZ);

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

    @Test
    void runtimeReplacesALocalProbeAuthorizerEvenAtTheSameEpoch() {
        String world = "fence-provenance-world";
        int chunkX = 6 << RegionPos.REGION_SHIFT;
        int chunkZ = -3 << RegionPos.REGION_SHIFT;
        LoomWriteFence.armLocalProbeRegion(world, 6, -3, 1);
        assertTrue(LoomWriteFence.hasAuthorizer(world, 6, -3));
        assertFalse(LoomWriteFence.hasSharedAuthorizer(world, 6, -3));

        Object runtime = new Object();
        AtomicInteger authorizations = new AtomicInteger();
        LoomWriteFence.armSharedRegion(world, 6, -3, 1,
                LoomWriteFence.fenceGeneration(world, 6, -3), runtime, null,
                (writeWorld, cx, cz, epoch) -> authorizations.incrementAndGet());

        assertTrue(LoomWriteFence.hasSharedAuthorizer(world, 6, -3, runtime));
        assertFalse(LoomWriteFence.hasSharedAuthorizer(world, 6, -3, new Object()));
        try (LoomWriteFence.CommitGuard guard = LoomWriteFence.beginCommit(world, chunkX, chunkZ, 1)) {
            guard.committed();
        }
        assertEquals(1, authorizations.get());
        LoomWriteFence.closeRegion(world, 6, -3);
    }

    @Test
    void staleGenerationCannotReopenOrReplaceAClosedRuntimeFence() {
        String world = "fence-runtime-generation-world";
        Object runtime = new Object();
        LoomWriteFence.armSharedRegion(world, 7, 2, 4, 0, runtime, null,
                (writeWorld, cx, cz, epoch) -> { });
        LoomWriteFence.closeRegion(world, 7, 2);
        assertEquals(1, LoomWriteFence.fenceGeneration(world, 7, 2));

        assertThrows(LoomEpochTable.FenceGenerationException.class,
                () -> LoomWriteFence.armSharedRegion(world, 7, 2, 4, 0, runtime, null,
                        (writeWorld, cx, cz, epoch) -> { }));

        assertTrue(LoomWriteFence.isClosed(world, 7, 2));
        assertFalse(LoomWriteFence.hasAuthorizer(world, 7, 2));
        assertEquals(0, LoomWriteFence.currentEpoch(world, 7, 2));
    }

    @Test
    void localProbeCannotDowngradeSharedClosedOrUnauthenticatedFences() {
        String world = "fence-local-downgrade-world";
        LoomWriteFence.armRegion(world, 8, 1, 2, (writeWorld, cx, cz, epoch) -> { });
        assertThrows(IllegalStateException.class, () -> LoomWriteFence.armLocalProbeRegion(world, 8, 1, 3));
        assertTrue(LoomWriteFence.hasSharedAuthorizer(world, 8, 1));

        LoomWriteFence.unregisterAuthorizerForTesting(world, 8, 1);
        assertThrows(IllegalStateException.class, () -> LoomWriteFence.armLocalProbeRegion(world, 8, 1, 3));
        LoomWriteFence.closeRegion(world, 8, 1);
        assertThrows(LoomEpochTable.RegionClosedException.class,
                () -> LoomWriteFence.armLocalProbeRegion(world, 8, 1, 3));
        assertThrows(IllegalStateException.class,
                () -> LoomWriteFence.activateSharedRegion(world, 8, 1, 3));
        assertTrue(LoomWriteFence.isClosed(world, 8, 1));
        assertFalse(LoomWriteFence.hasAuthorizer(world, 8, 1));
    }

    @Test
    void tickScopePinsAdmissionEpochsAndRejectsForeignRegions() {
        String world = "tick-epoch-scope-world";
        Object runtime = new Object();
        LoomWriteFence.armSharedRegion(world, 1, 1, 3, 0, runtime, null,
                (writeWorld, cx, cz, epoch) -> { });
        int chunkX = 1 << RegionPos.REGION_SHIFT;
        int chunkZ = 1 << RegionPos.REGION_SHIFT;
        try (LoomWriteFence.TickEpochScope ignored = LoomWriteFence.bindTickEpochs(world,
                Map.of(new RegionPos(1, 1), 3L))) {
            LoomWriteFence.armRegion(world, 1, 1, 4, (writeWorld, cx, cz, epoch) -> { });
            assertEquals(4, LoomWriteFence.currentEpoch(world, 1, 1));
            assertEquals(3, LoomWriteFence.capture(world, chunkX, chunkZ));
            int foreignChunkX = 2 << RegionPos.REGION_SHIFT;
            assertEquals(-1, LoomWriteFence.capture(world, foreignChunkX, chunkZ));
            assertEquals(0, LoomWriteFence.capture("another_world", foreignChunkX, chunkZ));
            LoomWriteFence.AuthorizationFailureException failure = assertThrows(
                    LoomWriteFence.AuthorizationFailureException.class,
                    () -> LoomWriteFence.beginCommit(world, foreignChunkX, chunkZ, -1));
            assertEquals("UNFENCED_WRITE", failure.status());
        }
        assertEquals(4, LoomWriteFence.capture(world, chunkX, chunkZ));
        LoomWriteFence.closeRegion(world, 1, 1);
    }

    @Test
    void conditionalRuntimeClosePreservesNewerAndForeignFences() {
        String world = "conditional-runtime-close-world";
        Object runtime = new Object();
        LoomWriteFence.armSharedRegion(world, 9, 9, 1, 0, runtime, null,
                (writeWorld, cx, cz, epoch) -> { });
        LoomWriteFence.armRegion(world, 9, 9, 2, (writeWorld, cx, cz, epoch) -> { });

        assertFalse(LoomWriteFence.closeSharedRegionIfCurrent(world, 9, 9, 1, runtime));
        assertFalse(LoomWriteFence.closeSharedRegionIfCurrent(world, 9, 9, 2, runtime));
        assertEquals(2, LoomWriteFence.currentEpoch(world, 9, 9));
        assertTrue(LoomWriteFence.hasAuthorizer(world, 9, 9));
        assertFalse(LoomWriteFence.isClosed(world, 9, 9));

        LoomWriteFence.armSharedRegion(world, 9, 9, 2,
                LoomWriteFence.fenceGeneration(world, 9, 9), runtime, null,
                (writeWorld, cx, cz, epoch) -> { });
        assertTrue(LoomWriteFence.closeSharedRegionIfCurrent(world, 9, 9, 2, runtime));
        assertTrue(LoomWriteFence.isClosed(world, 9, 9));
        assertFalse(LoomWriteFence.hasAuthorizer(world, 9, 9));
    }

    @Test
    void staleCommitGuardOutcomeIsRecordedOnceWithoutAuthorizationFailure() {
        String world = "fence-stale-guard-world";
        LoomWriteFence.armRegion(world, 2, 2, 3, (writeWorld, cx, cz, epoch) -> { });
        long discardedBefore = LoomWriteFence.discardedWrites();
        long authorizationFailuresBefore = LoomWriteFence.authorizationFailures();
        try (LoomWriteFence.CommitGuard guard = LoomWriteFence.beginCommit(
                world, 2 << RegionPos.REGION_SHIFT, 2 << RegionPos.REGION_SHIFT, 3)) {
            guard.stale();
            guard.stale();
        }
        assertEquals(discardedBefore + 1, LoomWriteFence.discardedWrites());
        assertEquals(authorizationFailuresBefore, LoomWriteFence.authorizationFailures());
        LoomWriteFence.closeRegion(world, 2, 2);
    }
}
