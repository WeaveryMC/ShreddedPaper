package io.multipaper.shreddedpaper.loom;

import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

@Suite
@SelectClasses({LoomEpochTableTest.class, LoomRegionCheckpointTest.class})
public final class LoomCheckpointTestSuite {
}
