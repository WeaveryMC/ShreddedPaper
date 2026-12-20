package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.LeaseCoordinator;
import mc.weavery.loom.region.LeaseTable;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.TickLeaseGate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

final class LoomRegionRuntimeLocalAuthorizationTest {
    private static final String NODE = "node-a";

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    private static Lease leader(String owner, long epoch) {
        return new Lease(epoch, owner, Lease.State.LEADER, Instant.now().plusSeconds(300), 0);
    }

    @Test
    void localAuthorizerRequiresCurrentLeaderLease() {
        RegionId region = new RegionId("fence-local-lease-world", 5, 6);
        LeaseTable leases = new LeaseTable(NODE, Duration.ZERO);
        leases.update(region, leader(NODE, 7));

        assertDoesNotThrow(() -> LoomRegionRuntime.requireLocalWriteLease(leases, NODE, region, 7));

        LoomWriteFence.AuthorizationFailureException wrongEpoch = assertThrows(
                LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomRegionRuntime.requireLocalWriteLease(leases, NODE, region, 8));
        assertEquals("LOCAL_LEASE", wrongEpoch.status());

        LoomWriteFence.AuthorizationFailureException wrongOwner = assertThrows(
                LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomRegionRuntime.requireLocalWriteLease(leases, "node-b", region, 7));
        assertEquals("LOCAL_LEASE", wrongOwner.status());

        leases.update(region, new Lease(7, NODE, Lease.State.LEADER, Instant.now().minusSeconds(1), 0));
        LoomWriteFence.AuthorizationFailureException expired = assertThrows(
                LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomRegionRuntime.requireLocalWriteLease(leases, NODE, region, 7));
        assertEquals("LOCAL_LEASE", expired.status());

        leases.update(region, new Lease(7, NODE, Lease.State.FOLLOWER, Instant.now().plusSeconds(300), 0));
        assertThrows(LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomRegionRuntime.requireLocalWriteLease(leases, NODE, region, 7));

        leases.revoke(region);
        assertThrows(LoomWriteFence.AuthorizationFailureException.class,
                () -> LoomRegionRuntime.requireLocalWriteLease(leases, NODE, region, 7));
    }

    @Test
    void armedRuntimeInstallsLocalAuthorizerWithoutAuthorizeWriteRpc() throws Exception {
        String world = "fence-local-runtime-world-a";
        int centerX = 4;
        int centerZ = -2;
        RegionId center = new RegionId(world, centerX, centerZ);
        LeaseTable leases = new LeaseTable(NODE, Duration.ZERO);
        for (RegionId region : center.lockFootprint()) {
            leases.update(region, leader(NODE, 9));
        }
        LeaseCoordinator coordinator = mock(LeaseCoordinator.class);
        TickLeaseGate gate = mock(TickLeaseGate.class);
        LoomRegionRuntime runtime = newRuntime(leases, coordinator, gate, Set.of(centerX + "," + centerZ));
        try {
            armWriteFence(runtime, center);
            assertTrue(LoomWriteFence.hasSharedAuthorizer(world, centerX, centerZ, runtime));

            int chunkX = centerX << RegionPos.REGION_SHIFT;
            int chunkZ = centerZ << RegionPos.REGION_SHIFT;
            long discardedBefore = LoomWriteFence.discardedWrites();
            long authorizationFailuresBefore = LoomWriteFence.authorizationFailures();

            try (LoomWriteFence.CommitGuard guard = LoomWriteFence.beginCommit(world, chunkX, chunkZ, 9)) {
                guard.committed();
            }
            assertEquals(discardedBefore, LoomWriteFence.discardedWrites());
            assertEquals(authorizationFailuresBefore, LoomWriteFence.authorizationFailures());

            // A local epoch that no longer matches the armed fence is a stale write.
            assertThrows(LoomEpochTable.StaleWriteException.class,
                    () -> LoomWriteFence.beginCommit(world, chunkX, chunkZ, 8));
            assertEquals(discardedBefore + 1, LoomWriteFence.discardedWrites());
            assertEquals(authorizationFailuresBefore, LoomWriteFence.authorizationFailures());

            // Losing the local lease must fail closed as an authorization failure, not as stale.
            leases.revoke(center);
            LoomWriteFence.AuthorizationFailureException failure = assertThrows(
                    LoomWriteFence.AuthorizationFailureException.class,
                    () -> LoomWriteFence.beginCommit(world, chunkX, chunkZ, 9));
            assertEquals("LOCAL_LEASE", failure.status());
            assertEquals(authorizationFailuresBefore + 1, LoomWriteFence.authorizationFailures());
            assertEquals(discardedBefore + 1, LoomWriteFence.discardedWrites());
        } finally {
            for (RegionId region : center.lockFootprint()) {
                LoomWriteFence.closeRegion(world, region.x(), region.z());
            }
        }
    }

    private static LoomRegionRuntime newRuntime(LeaseTable leases, LeaseCoordinator coordinator,
                                                TickLeaseGate gate, Set<String> ownedRegions) throws Exception {
        Constructor<LoomRegionRuntime> constructor = LoomRegionRuntime.class.getDeclaredConstructor(
                LeaseTable.class, LeaseCoordinator.class, TickLeaseGate.class, String.class,
                LoomRegionRuntime.RegionOwnership.class);
        constructor.setAccessible(true);
        return constructor.newInstance(leases, coordinator, gate, NODE,
                LoomRegionRuntime.RegionOwnership.parse(ownedRegions));
    }

    private static void armWriteFence(LoomRegionRuntime runtime, RegionId center) throws Exception {
        Method method = LoomRegionRuntime.class.getDeclaredMethod("armWriteFence", RegionId.class);
        method.setAccessible(true);
        try {
            method.invoke(runtime, center);
        } catch (InvocationTargetException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof Exception checked) {
                throw checked;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(cause);
        }
    }
}

@Suite
@SelectClasses(LoomRegionRuntimeLocalAuthorizationTest.class)
final class LoomRegionRuntimeLocalAuthorizationTestSuite {
}
