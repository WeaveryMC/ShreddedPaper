package io.multipaper.shreddedpaper.loom;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.v1.AcquireRequest;
import mc.weavery.loom.region.v1.ForceHandoffRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import mc.weavery.loom.region.v1.RenewRequest;
import mc.weavery.loom.worldstore.v1.CommitWorldDataRequest;
import mc.weavery.loom.worldstore.v1.ReadWorldDataRequest;
import mc.weavery.loom.worldstore.v1.ReadWorldHeadRequest;
import mc.weavery.loom.worldstore.v1.StoredWorldData;
import mc.weavery.loom.worldstore.v1.WorldDataHeadEntry;
import mc.weavery.loom.worldstore.v1.WorldDataReceipt;
import mc.weavery.loom.worldstore.v1.WorldHead;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtIo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldDataSavedDataTest {
    private static final String OVERWORLD = "minecraft:overworld";
    private static final String NETHER = "minecraft:the_nether";
    private static final String GLOBAL_CLOCK = "minecraft:world_clocks";
    private static final String GAME_RULES = "minecraft:game_rules";
    private static final String WEATHER = "minecraft:weather";

    @TempDir
    Path worldRoot;

    private MultiWorldAuthority authority;

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @BeforeEach
    void startAuthority() throws IOException {
        LoomWorldData.resetForTests();
        authority = new MultiWorldAuthority();
    }

    @AfterEach
    void stopAuthority() throws Exception {
        LoomWorldData.resetForTests();
        if (authority != null) {
            authority.close();
        }
    }

    private ShreddedPaperConfiguration.Loom config(boolean savedData) {
        ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.worldDataEnabled = true;
        config.worldDataWorld = OVERWORLD;
        config.nodeId = "node-a";
        config.sidecarAddress = authority.address();
        config.leaseDurationMillis = 30000;
        config.rpcTimeoutMillis = 10_000;
        config.worldDataSaveddataEnabled = savedData;
        return config;
    }

    private LoomWorldData.Settings settings(ShreddedPaperConfiguration.Loom config) {
        return LoomWorldData.Settings.from(config);
    }

    private LoomWorldData.SavedDataContext globalContext(LoomWorldData.Settings settings) {
        return new LoomWorldData.SavedDataContext(worldRoot, settings.world(), false,
                settings.withWorld(settings.world()));
    }

    private LoomWorldData.SavedDataContext dimensionContext(LoomWorldData.Settings settings, String dimension) {
        return new LoomWorldData.SavedDataContext(worldRoot, dimension, true, settings.withWorld(dimension));
    }

    private Path path(String relative) {
        return worldRoot.resolve(relative);
    }

    private void write(Path file, byte[] bytes) throws IOException {
        Files.createDirectories(file.getParent());
        Files.write(file, bytes);
    }

    private static byte[] nbt(String value) throws IOException {
        CompoundTag data = new CompoundTag();
        data.putString("value", value);
        CompoundTag root = new CompoundTag();
        root.put("data", data);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        NbtIo.writeCompressed(root, out);
        return out.toByteArray();
    }

    private static Properties markerProperties(Path file, String name) throws IOException {
        Properties properties = new Properties();
        try (var reader = Files.newBufferedReader(LoomWorldData.markerPathFor(file, name),
                StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        return properties;
    }

    @Test
    void savedDataAllowlistMatchesSourcePathsAndConfigDefaults() {
        ShreddedPaperConfiguration.Loom defaults = new ShreddedPaperConfiguration().new Loom();
        assertFalse(defaults.worldDataSaveddataEnabled);
        assertTrue(defaults.worldDataSaveddataExtraAllowlist.isEmpty());

        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(GLOBAL_CLOCK));
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(GAME_RULES));
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(WEATHER));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(GAME_RULES));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(WEATHER));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(GLOBAL_CLOCK));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:world_border"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:ender_dragon_fight"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:maps/0"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:command_storage"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:persistent_data_container"));

        assertEquals("data/minecraft/world_clocks.dat", LoomWorldData.globalSavedDataRelativePath(GLOBAL_CLOCK));
        assertEquals("dimensions/minecraft/the_nether/data/minecraft/game_rules.dat",
                LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES));

        Path level = path("level.dat");
        Path clock = path("data/minecraft/world_clocks.dat");
        assertEquals(level.resolveSibling(".loom-world-data-level.properties"), LoomWorldData.markerPath(level));
        assertEquals(level.resolveSibling(".loom-world-data-level.properties"),
                LoomWorldData.markerPathFor(level, "level.dat"));
        assertEquals(clock.resolveSibling(".loom-world-data-world_clocks.dat.properties"),
                LoomWorldData.markerPathFor(clock, "data/minecraft/world_clocks.dat"));

        ShreddedPaperConfiguration.Loom extra = config(true);
        extra.worldDataSaveddataExtraAllowlist = Set.of("dimension:minecraft:raids",
                "global:minecraft:custom_state");
        LoomWorldData.Settings settings = settings(extra);
        assertTrue(settings.savedDataEnabled());
        assertTrue(settings.savedDataDimensionAllowlist().contains("minecraft:raids"));
        assertTrue(settings.savedDataGlobalAllowlist().contains("minecraft:custom_state"));
        assertTrue(settings.savedDataDimensionAllowlist().contains(GAME_RULES),
                "extra allowlist must extend, not replace, the built-in allowlist");

        ShreddedPaperConfiguration.Loom badScope = config(true);
        badScope.worldDataSaveddataExtraAllowlist = Set.of("world:minecraft:raids");
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(badScope));
        ShreddedPaperConfiguration.Loom traversal = config(true);
        traversal.worldDataSaveddataExtraAllowlist = Set.of("dimension:minecraft:../evil");
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(traversal));
        ShreddedPaperConfiguration.Loom dynamic = config(true);
        dynamic.worldDataSaveddataExtraAllowlist = Set.of("global:minecraft:maps/0");
        // maps/0 is syntactically an id; it remains opt-in only when explicitly configured.
        assertTrue(LoomWorldData.Settings.from(dynamic).savedDataGlobalAllowlist().contains("minecraft:maps/0"));
    }

    @Test
    void disabledSavedDataIntegrationIsANoOp() throws Exception {
        ShreddedPaperConfiguration.Loom disabled = config(false);
        byte[] payload = nbt("clock");
        Path clock = path("data/minecraft/world_clocks.dat");
        write(clock, payload);

        LoomWorldData.Settings settings = settings(disabled);
        assertFalse(settings.savedDataEnabled());
        LoomWorldData.SavedDataContext context = globalContext(settings);
        assertTrue(LoomWorldData.afterSavedDataWrite(context, clock, GLOBAL_CLOCK, payload, true));
        assertEquals(0, authority.commitAttempts.size());
        assertEquals(0, authority.acquiredRegions.size());

        authority.putRemote(OVERWORLD, LoomWorldData.globalSavedDataRelativePath(GLOBAL_CLOCK), payload, "node-b");
        LoomWorldData.restoreGlobalSavedData(worldRoot, disabled);
        assertEquals(0, authority.acquiredRegions.size(), "disabled restore must not contact the sidecar");

        ShreddedPaperConfiguration.Loom worldDisabled = config(true);
        worldDisabled.worldDataEnabled = false;
        LoomWorldData.restoreGlobalSavedData(worldRoot, worldDisabled);
        LoomWorldData.restoreDimensionSavedData(worldRoot, NETHER, worldDisabled);
        assertEquals(0, authority.acquiredRegions.size(), "world-data-enabled=false is completely inert");
    }

    @Test
    void publishesIndependentEntriesAndRestoresWithBackup() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        byte[] clockV1 = nbt("clock-v1");
        byte[] rulesV1 = nbt("rules-v1");
        Path clock = path("data/minecraft/world_clocks.dat");
        Path rules = path("dimensions/minecraft/the_nether/data/minecraft/game_rules.dat");
        write(clock, clockV1);
        write(rules, rulesV1);

        assertTrue(LoomWorldData.afterSavedDataWrite(globalContext(settings), clock, GLOBAL_CLOCK, clockV1, true));
        assertTrue(LoomWorldData.afterSavedDataWrite(dimensionContext(settings, NETHER), rules, GAME_RULES, rulesV1,
                true));

        String clockName = "data/minecraft/world_clocks.dat";
        String rulesName = "dimensions/minecraft/the_nether/data/minecraft/game_rules.dat";
        assertArrayEquals(clockV1, authority.record(OVERWORLD, clockName).payload);
        assertArrayEquals(rulesV1, authority.record(NETHER, rulesName).payload);
        assertEquals(1L, authority.record(OVERWORLD, clockName).receipt().getSequence());
        assertEquals(1L, authority.record(NETHER, rulesName).receipt().getSequence());
        assertTrue(authority.acquiredRegions.contains(OVERWORLD + "|0|0"));
        assertTrue(authority.acquiredRegions.contains(NETHER + "|0|0"),
                "per-dimension metadata must use the (dimension,0,0) anchor lease");

        Properties clockMarker = markerProperties(clock, clockName);
        assertEquals("1", clockMarker.getProperty("format"));
        assertEquals(OVERWORLD, clockMarker.getProperty("world"));
        assertEquals(clockName, clockMarker.getProperty("name"));
        assertEquals("1", clockMarker.getProperty("version"));
        assertEquals("1", clockMarker.getProperty("sequence"));
        assertEquals(LoomWorldData.sha256Hex(clockV1), clockMarker.getProperty("checksum"));
        assertEquals("7", clockMarker.getProperty("writtenEpoch"));
        assertEquals("node-a", clockMarker.getProperty("writerNodeId"));
        assertEquals(String.valueOf(clockV1.length), clockMarker.getProperty("size"));
        Properties rulesMarker = markerProperties(rules, rulesName);
        assertEquals(NETHER, rulesMarker.getProperty("world"));
        assertEquals(rulesName, rulesMarker.getProperty("name"));
        assertEquals(String.valueOf(rulesV1.length), rulesMarker.getProperty("size"));
        assertTrue(LoomWorldData.markerPathFor(clock, clockName).getFileName().toString()
                .equals(".loom-world-data-world_clocks.dat.properties"));
        assertTrue(Files.exists(LoomWorldData.markerPathFor(clock, clockName)));

        // Restart: remove local files and markers, restore from authority through both hooks.
        Files.delete(clock);
        Files.delete(LoomWorldData.markerPathFor(clock, clockName));
        Files.delete(rules);
        Files.delete(LoomWorldData.markerPathFor(rules, rulesName));
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        LoomWorldData.restoreDimensionSavedData(worldRoot, NETHER, config);
        assertArrayEquals(clockV1, Files.readAllBytes(clock));
        assertArrayEquals(rulesV1, Files.readAllBytes(rules));
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, clockName), settings, clockName)
                        .state());
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(rules, rulesName), settings.withWorld(NETHER),
                        rulesName).state());

        // Newer remote data replaces local atomically and preserves the previous local bytes in a backup.
        byte[] clockV2 = nbt("clock-v2");
        byte[] rulesV2 = nbt("rules-v2");
        authority.putRemote(OVERWORLD, clockName, clockV2, "node-b");
        authority.putRemote(NETHER, rulesName, rulesV2, "node-b");
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        LoomWorldData.restoreDimensionSavedData(worldRoot, NETHER, config);
        assertArrayEquals(clockV2, Files.readAllBytes(clock));
        assertArrayEquals(clockV1, Files.readAllBytes(clock.resolveSibling("world_clocks.dat.loom-backup")));
        assertArrayEquals(rulesV2, Files.readAllBytes(rules));
        assertArrayEquals(rulesV1, Files.readAllBytes(rules.resolveSibling("game_rules.dat.loom-backup")));
        assertEquals(String.valueOf(clockV2.length),
                markerProperties(clock, clockName).getProperty("size"));
        assertTrue(LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, clockName), settings, clockName)
                .version().version() > 1L);
        assertTrue(LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(rules, rulesName),
                settings.withWorld(NETHER), rulesName).version().version() > 1L);
    }

    @Test
    void restoreRejectsBadNbtBadChecksumAndOffline() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataRestoreFallbackEnabled = true;
        String name = "data/minecraft/world_clocks.dat";
        Path clock = path(name);

        byte[] badNbt = "this-is-not-gzip-nbt".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(OVERWORLD, name, badNbt, "node-b");
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertFalse(Files.exists(clock), "bad remote NBT must not be written locally");
        assertFalse(Files.exists(LoomWorldData.markerPathFor(clock, name)));

        byte[] valid = nbt("valid");
        authority.putRemoteBadChecksum(OVERWORLD, name, valid, "node-b");
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertFalse(Files.exists(clock), "bad remote checksum must not be written locally");
        assertFalse(Files.exists(LoomWorldData.markerPathFor(clock, name)));

        authority.clearRemote();
        authority.putRemote(OVERWORLD, name, valid, "node-b");
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        assertArrayEquals(valid, Files.readAllBytes(clock));

        final int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        ShreddedPaperConfiguration.Loom offline = config(true);
        offline.sidecarAddress = "127.0.0.1:" + closedPort;
        offline.rpcTimeoutMillis = 1000;
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, offline));
        assertArrayEquals(valid, Files.readAllBytes(clock),
                "SavedData must never fall back to local data when the authority is unavailable");

        // Marker-ABSENT local data with no remote record also fails closed (no fallback).
        authority.clearRemote();
        Files.delete(LoomWorldData.markerPathFor(clock, name));
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertArrayEquals(valid, Files.readAllBytes(clock));
        assertFalse(Files.exists(LoomWorldData.markerPathFor(clock, name)));
    }

    @Test
    void restoreFailsClosedOnConflictsCorruptLocalAndUnsupportedDimension() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataRestoreFallbackEnabled = true;
        LoomWorldData.Settings settings = settings(config);
        String name = "data/minecraft/world_clocks.dat";
        Path clock = path(name);
        byte[] local = nbt("local");
        byte[] remote = nbt("remote");
        write(clock, local);
        authority.putRemote(OVERWORLD, name, remote, "node-b");
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertArrayEquals(local, Files.readAllBytes(clock));
        assertFalse(Files.exists(LoomWorldData.markerPathFor(clock, name)));

        Files.writeString(LoomWorldData.markerPathFor(clock, name), "broken-marker");
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertArrayEquals(local, Files.readAllBytes(clock));

        Files.delete(LoomWorldData.markerPathFor(clock, name));
        Files.delete(clock);
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        assertArrayEquals(remote, Files.readAllBytes(clock));

        byte[] corrupt = "corrupt-local".getBytes(StandardCharsets.UTF_8);
        Files.write(clock, corrupt);
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreGlobalSavedData(worldRoot, config));
        assertArrayEquals(corrupt, Files.readAllBytes(clock), "corrupt local file is preserved as evidence");
        try (var files = Files.list(clock.getParent())) {
            assertTrue(files.anyMatch(path -> path.getFileName().toString()
                    .startsWith("world_clocks.dat.loom-quarantine-")));
        }

        long before = authority.acquiredRegions.size();
        assertThrows(RuntimeException.class,
                () -> LoomWorldData.restoreDimensionSavedData(worldRoot, "custom:deep/space", config));
        assertEquals(before, authority.acquiredRegions.size(),
                "unsupported dimension world key must fail before contacting the authority");

        // A marker whose identity or size does not match is rejected.
        Path other = path("dimensions/minecraft/the_nether/data/minecraft/game_rules.dat");
        authority.putRemote(NETHER, LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES),
                nbt("rules"), "node-b");
        LoomWorldData.restoreDimensionSavedData(worldRoot, NETHER, config);
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(other,
                        "dimensions/minecraft/the_nether/data/minecraft/game_rules.dat"), settings.withWorld(NETHER),
                        "dimensions/minecraft/the_nether/data/minecraft/game_rules.dat").state());
    }

    @Test
    void oversizedPayloadsAndNonAllowlistedFilesAreRejected() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext global = globalContext(settings);
        Path clock = path("data/minecraft/world_clocks.dat");
        byte[] huge = new byte[LoomWorldData.MAX_PAYLOAD_BYTES + 1];
        assertFalse(LoomWorldData.afterSavedDataWrite(global, clock, GLOBAL_CLOCK, huge, true));
        assertEquals(0, authority.commitAttempts.size());
        assertFalse(Files.exists(LoomWorldData.markerPathFor(clock, "data/minecraft/world_clocks.dat")));

        byte[] valid = nbt("clock");
        Path scoreboard = path("data/minecraft/scoreboard.dat");
        assertTrue(LoomWorldData.afterSavedDataWrite(global, scoreboard, "minecraft:scoreboard", valid, true),
                "non-allowlisted SavedData must remain local-only and return true");
        assertEquals(0, authority.commitAttempts.size());

        byte[] weather = nbt("weather");
        Path wrongPath = path("data/minecraft/weather.dat");
        assertFalse(LoomWorldData.afterSavedDataWrite(global, wrongPath, GLOBAL_CLOCK, weather, true),
                "allowlisted id under the wrong path must be rejected");
        assertTrue(LoomWorldData.afterSavedDataWrite(global, path("data/minecraft/game_rules.dat"), GAME_RULES,
                weather, true), "dimension-only ids remain local-only in the global storage");
        assertEquals(0, authority.commitAttempts.size());

        // Common dynamic/plugin files are not in the default allowlist.
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:maps/0"));
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:command_storage"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:persistent_data_container"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:metadata"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:level_overrides"));
    }

    @Test
    void pendingUnconfirmedIsIsolatedPerFileAndRetriedWithSameOperation() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        byte[] rules = nbt("rules");
        byte[] weather = nbt("weather");
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        write(rulesFile, rules);
        write(weatherFile, weather);

        authority.failCommit(Status.Code.UNAVAILABLE, false, rulesName);
        assertFalse(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rules, true));
        assertEquals(1, authority.commitAttempts.size());
        assertEquals(rulesName, authority.commitAttempts.get(0).getName());
        UUID rulesOperation = uuid(authority.commitAttempts.get(0).getOperationId());
        assertFalse(Files.exists(LoomWorldData.markerPathFor(rulesFile, rulesName)));

        assertTrue(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER, weather, true),
                "an UNCONFIRMED pending operation for one file must not block another file");
        assertEquals(1L, authority.record(NETHER, weatherName).receipt().getSequence());

        authority.clearCommitFailure();
        assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rules, true));
        List<CommitWorldDataRequest> rulesAttempts = authority.commitAttempts.stream()
                .filter(request -> rulesName.equals(request.getName())).toList();
        assertEquals(2, rulesAttempts.size());
        assertEquals(rulesOperation, uuid(rulesAttempts.get(1).getOperationId()));
        assertEquals(rulesAttempts.get(0).getPreviousSequence(), rulesAttempts.get(1).getPreviousSequence());
        assertArrayEquals(rules, rulesAttempts.get(1).getPayload().toByteArray());
        assertEquals(1L, authority.record(NETHER, rulesName).receipt().getSequence());
        assertEquals(1L, authority.record(NETHER, weatherName).receipt().getSequence());
    }

    @Test
    void flushWaitsForPublicationAndFailurePreservesMarker() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = globalContext(settings);
        String name = "data/minecraft/world_clocks.dat";
        Path clock = path(name);
        byte[] v1 = nbt("clock-v1");
        write(clock, v1);
        assertTrue(LoomWorldData.afterSavedDataWrite(context, clock, GLOBAL_CLOCK, v1, true));

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(name, entered, release);
        byte[] v2 = nbt("clock-v2");
        Files.write(clock, v2);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> result = caller.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, clock, GLOBAL_CLOCK, v2, true));
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            assertFalse(result.isDone(), "flush=true must wait for the publish completion");
            release.countDown();
            assertTrue(result.get(10L, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            caller.shutdownNow();
        }
        assertEquals(2L, authority.record(OVERWORLD, name).receipt().getSequence());
        assertEquals(2L, LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, name), settings, name)
                .version().version());

        authority.failCommit(Status.Code.ABORTED, false, name);
        byte[] v3 = nbt("clock-v3");
        Files.write(clock, v3);
        assertFalse(LoomWorldData.afterSavedDataWrite(context, clock, GLOBAL_CLOCK, v3, true));
        assertEquals(2L, LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, name), settings, name)
                .version().version(), "a rejected commit must not advance the marker");
        assertEquals(2L, authority.record(OVERWORLD, name).receipt().getSequence());
    }

    @Test
    void asyncSavedDataPublishUsesBoundedCoalescingQueue() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataMaxPendingPublishes = 1;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
            String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
            byte[] rules = nbt("rules");
            byte[] weather = nbt("weather");
            Path rulesFile = path(rulesName);
            Path weatherFile = path(weatherName);
            write(rulesFile, rules);
            write(weatherFile, weather);
            assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rules, false));
            assertFalse(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER, weather, false),
                    "a new file beyond max-pending-publishes must be rejected while the queue is held");
            assertEquals(1L, LoomWorldData.rejectedPublishesForTests());
            gate.countDown();
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            assertNotNull(authority.record(NETHER, rulesName));
            assertNull(authority.record(NETHER, weatherName));
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void levelDataPublishAndRestoreRemainCompatibleWithSavedDataEnabled() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        Path level = path("level.dat");
        byte[] levelBytes = "level-bytes".getBytes(StandardCharsets.UTF_8);
        Files.write(level, levelBytes);
        assertTrue(LoomWorldData.publishLevelData(level, levelBytes, settings));
        assertArrayEquals(levelBytes, authority.record(OVERWORLD, "level.dat").payload);
        assertEquals(".loom-world-data-level.properties",
                LoomWorldData.markerPath(level).getFileName().toString());
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals("level.dat", markerProperties(level, "level.dat").getProperty("name"));
        assertEquals(OVERWORLD, markerProperties(level, "level.dat").getProperty("world"));

        // An old-style marker without the optional size field is still accepted for level.dat.
        authority.putRemote(OVERWORLD, "level.dat", levelBytes, "node-b");
        Files.delete(LoomWorldData.markerPath(level));
        LoomWorldData.restoreBeforeWorldLoad(level, config);
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());
        assertArrayEquals(levelBytes, Files.readAllBytes(level));
    }

    private static UUID uuid(ByteString value) {
        byte[] bytes = value.toByteArray();
        long most = 0L;
        long least = 0L;
        for (int index = 0; index < 8; index++) {
            most = most << 8 | bytes[index] & 0xffL;
            least = least << 8 | bytes[index + 8] & 0xffL;
        }
        return new UUID(most, least);
    }

    private static final class MultiWorldAuthority implements AutoCloseable {
        private static final long EPOCH = 7L;
        private final String nodeId = "node-a";
        private final Server server;
        private final Map<String, Map<String, Record>> worlds = new LinkedHashMap<>();
        private final Map<String, LeaseState> leases = new HashMap<>();
        private final List<String> acquiredRegions = new CopyOnWriteArrayList<>();
        private final List<CommitWorldDataRequest> commitAttempts = new CopyOnWriteArrayList<>();
        private final AtomicLong worldVersion = new AtomicLong();
        private final Object lock = new Object();
        private volatile Status.Code commitFailure;
        private volatile boolean commitFailureAfterApply;
        private volatile String commitFailureName;
        private volatile boolean corruptReadReceipt;
        private volatile CountDownLatch commitEntered;
        private volatile CountDownLatch commitRelease;
        private volatile String blockedCommitName;

        MultiWorldAuthority() throws IOException {
            ServerBuilder<?> builder = ServerBuilder.forPort(0);
            builder.addService(new RegionService());
            builder.addService(new WorldService());
            this.server = builder.build().start();
        }

        String address() {
            return "127.0.0.1:" + this.server.getPort();
        }

        Record record(String world, String name) {
            synchronized (this.lock) {
                Map<String, Record> records = this.worlds.get(world);
                return records == null ? null : records.get(name);
            }
        }

        void putRemote(String world, String name, byte[] payload, String writer) {
            putRemote(world, name, payload, checksum(payload), writer);
        }

        void putRemoteBadChecksum(String world, String name, byte[] payload, String writer) {
            putRemote(world, name, payload, checksum("bad-checksum".getBytes(StandardCharsets.UTF_8)), writer);
        }

        private void putRemote(String world, String name, byte[] payload, ByteString checksum, String writer) {
            synchronized (this.lock) {
                Map<String, Record> records = this.worlds.computeIfAbsent(world, ignored -> new LinkedHashMap<>());
                Record previous = records.get(name);
                long previousSequence = previous == null ? 0L : previous.receipt().getSequence();
                long version = this.worldVersion.incrementAndGet();
                WorldDataReceipt receipt = receipt(world, name, checksum, writer, previousSequence + 1L, version,
                        ByteString.copyFrom(uuidBytes()));
                records.put(name, new Record(receipt, payload.clone(), previousSequence));
            }
        }

        void clearRemote() {
            synchronized (this.lock) {
                this.worlds.clear();
            }
        }

        void failCommit(Status.Code code, boolean afterApply, String name) {
            this.commitFailure = code;
            this.commitFailureAfterApply = afterApply;
            this.commitFailureName = name;
        }

        void clearCommitFailure() {
            this.commitFailure = null;
            this.commitFailureAfterApply = false;
            this.commitFailureName = null;
        }

        void blockNextCommit(String name, CountDownLatch entered, CountDownLatch release) {
            this.blockedCommitName = name;
            this.commitEntered = entered;
            this.commitRelease = release;
        }

        @Override
        public void close() throws Exception {
            this.server.shutdownNow();
            this.server.awaitTermination(5L, TimeUnit.SECONDS);
        }

        private WorldDataReceipt receipt(String world, String name, ByteString checksum, String writer, long sequence,
                                         long version, ByteString operationId) {
            return WorldDataReceipt.newBuilder().setWorld(world).setName(name).setSequence(sequence)
                    .setVersion(version).setWrittenEpoch(EPOCH).setOperationId(operationId)
                    .setWriterNodeId(writer).setChecksum(checksum).build();
        }

        private static String regionKey(AcquireRequest request) {
            return request.getRegion().getWorld() + "|" + request.getRegion().getX() + "|"
                    + request.getRegion().getZ();
        }

        private final class RegionService extends RegionServiceGrpc.RegionServiceImplBase {
            @Override
            public void acquire(AcquireRequest request, StreamObserver<LeaseResponse> observer) {
                if (!nodeId.equals(request.getNodeId())) {
                    observer.onError(Status.PERMISSION_DENIED.withDescription("node mismatch").asRuntimeException());
                    return;
                }
                String region = regionKey(request);
                Instant now = Instant.now();
                LeaseState lease;
                synchronized (lock) {
                    acquiredRegions.add(region);
                    LeaseState active = leases.get(region);
                    if (active != null && active.expiresAt().isAfter(now)) {
                        if (!active.owner().equals(nodeId)) {
                            observer.onError(Status.FAILED_PRECONDITION
                                    .withDescription("anchor lease is held by another owner").asRuntimeException());
                            return;
                        }
                        // Same owner: Acquire returns the current grant without extending TTL.
                        lease = active;
                    } else {
                        lease = new LeaseState(EPOCH, nodeId, "leader",
                                now.plusMillis(request.getLeaseDurationMs()));
                        leases.put(region, lease);
                    }
                }
                observer.onNext(leaseResponse(lease));
                observer.onCompleted();
            }

            @Override
            public void renew(RenewRequest request, StreamObserver<LeaseResponse> observer) {
                if (!nodeId.equals(request.getNodeId())) {
                    observer.onError(Status.PERMISSION_DENIED.withDescription("node mismatch").asRuntimeException());
                    return;
                }
                String region = request.getRegion().getWorld() + "|" + request.getRegion().getX() + "|"
                        + request.getRegion().getZ();
                Instant now = Instant.now();
                LeaseState lease;
                synchronized (lock) {
                    LeaseState active = leases.get(region);
                    if (active == null || active.epoch() != request.getEpoch()
                            || !active.owner().equals(request.getNodeId())
                            || !active.expiresAt().isAfter(now)) {
                        observer.onError(Status.FAILED_PRECONDITION
                                .withDescription("anchor lease is not held or already expired").asRuntimeException());
                        return;
                    }
                    lease = new LeaseState(active.epoch(), active.owner(), "leader",
                            now.plusMillis(request.getLeaseDurationMs()));
                    leases.put(region, lease);
                }
                observer.onNext(leaseResponse(lease));
                observer.onCompleted();
            }

            @Override
            public void forceHandoff(ForceHandoffRequest request, StreamObserver<LeaseResponse> observer) {
                observer.onError(Status.FAILED_PRECONDITION.withDescription("force handoff not expected in this fake")
                        .asRuntimeException());
            }
        }

        private static LeaseResponse leaseResponse(LeaseState lease) {
            return LeaseResponse.newBuilder().setEpoch(lease.epoch()).setOwner(lease.owner())
                    .setState(lease.state())
                    .setLeaseExpiresAt(Timestamp.newBuilder().setSeconds(lease.expiresAt().getEpochSecond())
                            .setNanos(lease.expiresAt().getNano()))
                    .setSequence(1L).build();
        }

        private final class WorldService extends WorldStoreServiceGrpc.WorldStoreServiceImplBase {
            @Override
            public void commitWorldData(CommitWorldDataRequest request,
                                        StreamObserver<WorldDataReceipt> observer) {
                commitAttempts.add(request);
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner or stale epoch")
                            .asRuntimeException());
                    return;
                }
                Record result = null;
                Status.Code failure = null;
                boolean failureAfterApply = false;
                CountDownLatch entered;
                CountDownLatch release;
                synchronized (lock) {
                    Map<String, Record> records = worlds.computeIfAbsent(request.getWorld(),
                            ignored -> new LinkedHashMap<>());
                    Record existing = records.get(request.getName());
                    if (existing != null && existing.receipt().getOperationId().equals(request.getOperationId())) {
                        if (existing.previousSequence() == request.getPreviousSequence()
                                && existing.receipt().getChecksum().equals(
                                checksum(request.getPayload().toByteArray()))) {
                            result = existing;
                        } else {
                            observer.onError(Status.ALREADY_EXISTS.withDescription("operation mismatch")
                                    .asRuntimeException());
                            return;
                        }
                    } else {
                        long expected = existing == null ? 0L : existing.receipt().getSequence();
                        if (request.getPreviousSequence() != expected) {
                            observer.onError(Status.ABORTED.withDescription("previous sequence mismatch")
                                    .asRuntimeException());
                            return;
                        }
                        if (commitFailure != null && !commitFailureAfterApply
                                && (commitFailureName == null || commitFailureName.equals(request.getName()))) {
                            observer.onError(Status.fromCode(commitFailure)
                                    .withDescription("injected before apply").asRuntimeException());
                            return;
                        }
                        entered = commitEntered;
                        release = commitRelease;
                        if (entered != null && request.getName().equals(blockedCommitName)) {
                            commitEntered = null;
                            commitRelease = null;
                            blockedCommitName = null;
                            entered.countDown();
                            try {
                                if (!release.await(15L, TimeUnit.SECONDS)) {
                                    observer.onError(Status.DEADLINE_EXCEEDED
                                            .withDescription("blocked commit timed out").asRuntimeException());
                                    return;
                                }
                            } catch (InterruptedException failureInterrupted) {
                                Thread.currentThread().interrupt();
                                observer.onError(Status.CANCELLED
                                        .withDescription("blocked commit interrupted").asRuntimeException());
                                return;
                            }
                        }
                        long sequence = request.getPreviousSequence() + 1L;
                        long version = worldVersion.incrementAndGet();
                        WorldDataReceipt receipt = receipt(request.getWorld(), request.getName(),
                                checksum(request.getPayload().toByteArray()), request.getNodeId(), sequence, version,
                                request.getOperationId());
                        Record record = new Record(receipt, request.getPayload().toByteArray(),
                                request.getPreviousSequence());
                        records.put(request.getName(), record);
                        result = record;
                        if (commitFailure != null && commitFailureAfterApply
                                && (commitFailureName == null || commitFailureName.equals(request.getName()))) {
                            failure = commitFailure;
                            failureAfterApply = true;
                        }
                    }
                }
                if (result != null && !failureAfterApply) {
                    observer.onNext(result.receipt());
                    observer.onCompleted();
                } else if (failure != null) {
                    observer.onError(Status.fromCode(failure).withDescription("injected after apply")
                            .asRuntimeException());
                }
            }

            @Override
            public void readWorldData(ReadWorldDataRequest request, StreamObserver<StoredWorldData> observer) {
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner").asRuntimeException());
                    return;
                }
                Record record;
                synchronized (lock) {
                    Map<String, Record> records = worlds.get(request.getWorld());
                    record = records == null ? null : records.get(request.getName());
                    if (record != null) {
                        record = new Record(record.receipt(), record.payload(), record.previousSequence());
                    }
                }
                if (record == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("missing world data").asRuntimeException());
                    return;
                }
                WorldDataReceipt receipt = record.receipt();
                if (corruptReadReceipt) {
                    receipt = receipt.toBuilder().setChecksum(ByteString.copyFrom(new byte[32])).build();
                }
                observer.onNext(StoredWorldData.newBuilder().setReceipt(receipt)
                        .setPayload(ByteString.copyFrom(record.payload())).build());
                observer.onCompleted();
            }

            @Override
            public void readWorldHead(ReadWorldHeadRequest request, StreamObserver<WorldHead> observer) {
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner").asRuntimeException());
                    return;
                }
                List<Record> sorted;
                synchronized (lock) {
                    Map<String, Record> records = worlds.get(request.getWorld());
                    sorted = records == null ? new ArrayList<>() : new ArrayList<>(records.values());
                }
                sorted.sort(Comparator.comparing(record -> record.receipt().getName()));
                WorldHead.Builder head = WorldHead.newBuilder().setWorld(request.getWorld());
                Record latest = null;
                for (Record record : sorted) {
                    WorldDataReceipt receipt = record.receipt();
                    head.addEntries(WorldDataHeadEntry.newBuilder().setName(receipt.getName())
                            .setSequence(receipt.getSequence()).setVersion(receipt.getVersion())
                            .setWrittenEpoch(receipt.getWrittenEpoch()).setWriterNodeId(receipt.getWriterNodeId())
                            .setChecksum(receipt.getChecksum()).build());
                    if (latest == null || receipt.getVersion() > latest.receipt().getVersion()) {
                        latest = record;
                    }
                }
                if (latest != null) {
                    head.setVersion(latest.receipt().getVersion())
                            .setWrittenEpoch(latest.receipt().getWrittenEpoch())
                            .setWriterNodeId(latest.receipt().getWriterNodeId());
                }
                observer.onNext(head.build());
                observer.onCompleted();
            }
        }

        private record Record(WorldDataReceipt receipt, byte[] payload, long previousSequence) {
        }

        private record LeaseState(long epoch, String owner, String state, Instant expiresAt) {
        }
    }

    private static byte[] uuidBytes() {
        UUID uuid = UUID.randomUUID();
        byte[] bytes = new byte[16];
        for (int index = 0; index < 8; index++) {
            bytes[index] = (byte) (uuid.getMostSignificantBits() >>> (56 - index * 8));
            bytes[index + 8] = (byte) (uuid.getLeastSignificantBits() >>> (56 - index * 8));
        }
        return bytes;
    }

    private static ByteString checksum(byte[] payload) {
        try {
            return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }
}
