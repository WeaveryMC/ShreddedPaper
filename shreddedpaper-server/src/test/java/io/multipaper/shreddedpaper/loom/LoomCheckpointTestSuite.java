package io.multipaper.shreddedpaper.loom;

import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

@Suite
@SelectClasses({LoomEpochTableTest.class, LoomRegionCheckpointTest.class, LoomCheckpointFixtureTest.class,
        LoomRegionOwnershipTest.class, LoomGameplayAdmissionTest.class, LoomWriteFenceTest.class, LoomWorldStoreCodecTest.class,
        LoomWorldStoreOperationTest.class, LoomRegionSnapshotOperationTest.class,
        LoomWorldStoreRegionTest.class, LoomWorldStoreAutoSaveTest.class, LoomWorldStoreAutoRestoreTest.class,
        LoomWorldStoreStartupRestoreTest.class, LoomGameplayDiskAuditTest.class, LoomStandbyGateTest.class, LoomJoinWarmupTest.class})
public final class LoomCheckpointTestSuite {
}
