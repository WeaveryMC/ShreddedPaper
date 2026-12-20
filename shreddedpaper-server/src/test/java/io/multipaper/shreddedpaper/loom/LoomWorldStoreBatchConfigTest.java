package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreBatchConfigTest {
    private static final Set<String> REQUIRED_REGION = Set.of("0,0");

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void batchConfigDefaultsAreDisabledAndBounded() {
        ShreddedPaperConfiguration root = new ShreddedPaperConfiguration();
        ShreddedPaperConfiguration.Loom config = root.new Loom();

        assertFalse(config.worldStoreBatchCommitEnabled);
        assertEquals(32, config.worldStoreBatchMaxEntries);
        assertEquals(2, config.worldStoreBatchMaxDelayMillis);
        assertEquals(2, config.worldStoreBatchMaxAttempts);
    }

    @Test
    void validateConfigAcceptsBatchBoundaries() throws Exception {
        ShreddedPaperConfiguration.Loom config = validOnlineConfig();
        config.worldStoreBatchCommitEnabled = true;
        config.worldStoreBatchMaxEntries = 1;
        config.worldStoreBatchMaxDelayMillis = 0;
        config.worldStoreBatchMaxAttempts = 1;
        assertEquals(1, validate(config).size());

        config.worldStoreBatchMaxEntries = 64;
        config.worldStoreBatchMaxDelayMillis = 100;
        config.worldStoreBatchMaxAttempts = 5;
        assertEquals(1, validate(config).size());
    }

    @Test
    void validateConfigRejectsBatchEntryBounds() throws Exception {
        ShreddedPaperConfiguration.Loom config = validOnlineConfig();
        config.worldStoreBatchCommitEnabled = true;
        config.worldStoreBatchMaxEntries = 0;
        assertInvalidBatchConfig(config);

        config.worldStoreBatchMaxEntries = 65;
        assertInvalidBatchConfig(config);
    }

    @Test
    void validateConfigRejectsBatchDelayBounds() throws Exception {
        ShreddedPaperConfiguration.Loom config = validOnlineConfig();
        config.worldStoreBatchCommitEnabled = true;
        config.worldStoreBatchMaxDelayMillis = -1;
        assertInvalidBatchConfig(config);

        config.worldStoreBatchMaxDelayMillis = 101;
        assertInvalidBatchConfig(config);
    }

    @Test
    void validateConfigRejectsBatchAttemptBounds() throws Exception {
        ShreddedPaperConfiguration.Loom config = validOnlineConfig();
        config.worldStoreBatchCommitEnabled = true;
        config.worldStoreBatchMaxAttempts = 0;
        assertInvalidBatchConfig(config);

        config.worldStoreBatchMaxAttempts = 6;
        assertInvalidBatchConfig(config);
    }

    @Test
    void invalidBatchBoundsStillFailWhenBatchingIsDisabled() throws Exception {
        ShreddedPaperConfiguration.Loom config = validOnlineConfig();
        config.worldStoreBatchCommitEnabled = false;
        config.worldStoreBatchMaxEntries = 0;
        assertInvalidBatchConfig(config);

        config.worldStoreBatchMaxEntries = 32;
        config.worldStoreBatchMaxDelayMillis = 101;
        assertInvalidBatchConfig(config);
    }

    @Test
    void batchIoThreadWarningOnlyAppliesWhenEnabledAndBelowTwoThreads() {
        assertFalse(LoomWorldStoreOnline.shouldWarnBatchIoThreads(1, false));
        assertTrue(LoomWorldStoreOnline.shouldWarnBatchIoThreads(1, true));
        assertFalse(LoomWorldStoreOnline.shouldWarnBatchIoThreads(2, true));
        assertFalse(LoomWorldStoreOnline.shouldWarnBatchIoThreads(4, true));
    }

    private static void assertInvalidBatchConfig(ShreddedPaperConfiguration.Loom config) throws Exception {
        InvocationTargetException failure = assertThrows(InvocationTargetException.class, () -> validate(config));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    private static Set<?> validate(ShreddedPaperConfiguration.Loom config) throws Exception {
        Method method = LoomWorldStoreOnline.class.getDeclaredMethod("validateConfig",
                ShreddedPaperConfiguration.Loom.class);
        method.setAccessible(true);
        return (Set<?>) method.invoke(null, config);
    }

    private static ShreddedPaperConfiguration.Loom validOnlineConfig() {
        ShreddedPaperConfiguration root = new ShreddedPaperConfiguration();
        ShreddedPaperConfiguration.Loom config = root.new Loom();
        config.enabled = true;
        config.worldStoreEnabled = true;
        config.nodeId = "node-a";
        config.ownedRegions = REQUIRED_REGION;
        return config;
    }
}

@Suite
@SelectClasses(LoomWorldStoreBatchConfigTest.class)
final class LoomWorldStoreBatchConfigTestSuite {
}
