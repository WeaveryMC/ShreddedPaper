package io.multipaper.shreddedpaper.loom;

import com.google.protobuf.ByteString;
import com.mojang.serialization.Codec;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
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
import net.minecraft.core.RegistryAccess;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.resources.Identifier;
import net.minecraft.util.datafix.DataFixTypes;
import net.minecraft.util.datafix.DataFixers;
import net.minecraft.world.level.saveddata.SavedData;
import net.minecraft.world.level.saveddata.SavedDataType;
import net.minecraft.world.level.storage.SavedDataStorage;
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
import java.util.concurrent.atomic.AtomicInteger;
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

    private static byte[] emptyDataNbt() throws IOException {
        CompoundTag root = new CompoundTag();
        root.put("data", new CompoundTag());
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

    private static final SavedDataType<TestSavedData> TEST_WEATHER_TYPE = new SavedDataType<>(
            Identifier.withDefaultNamespace("weather"),
            () -> new TestSavedData(""),
            CompoundTag.CODEC.xmap(tag -> new TestSavedData(tag.getStringOr("value", "")), data -> {
                CompoundTag tag = new CompoundTag();
                tag.putString("value", data.value);
                return tag;
            }),
            DataFixTypes.SAVED_DATA_WEATHER);

    private static final SavedDataType<TestSavedData> TEST_GAME_RULES_TYPE = new SavedDataType<>(
            Identifier.withDefaultNamespace("game_rules"),
            () -> new TestSavedData(""),
            CompoundTag.CODEC.xmap(tag -> new TestSavedData(tag.getStringOr("value", "")), data -> {
                CompoundTag tag = new CompoundTag();
                tag.putString("value", data.value);
                return tag;
            }),
            DataFixTypes.SAVED_DATA_WEATHER);

    private static final SavedDataType<TestSavedData> TEST_LOCAL_STATE_TYPE = new SavedDataType<>(
            Identifier.withDefaultNamespace("custom_local_state"),
            () -> new TestSavedData(""),
            CompoundTag.CODEC.xmap(tag -> new TestSavedData(tag.getStringOr("value", "")), data -> {
                CompoundTag tag = new CompoundTag();
                tag.putString("value", data.value);
                return tag;
            }),
            DataFixTypes.SAVED_DATA_WEATHER);

    private static final class TestSavedData extends SavedData {
        String value;

        TestSavedData(final String value) {
            this.value = value;
        }
    }

    private SavedDataStorage storage(final Path dataFolder, final LoomWorldData.SavedDataContext context) {
        final SavedDataStorage storage = new SavedDataStorage(dataFolder, DataFixers.getDataFixer(),
                RegistryAccess.EMPTY);
        if (context != null) {
            storage.loomAttachWorldData(context);
        }
        return storage;
    }

    @Test
    void savedDataAllowlistMatchesSourcePathsAndConfigDefaults() {
        ShreddedPaperConfiguration.Loom defaults = new ShreddedPaperConfiguration().new Loom();
        assertFalse(defaults.worldDataSaveddataEnabled);
        assertTrue(defaults.worldDataSaveddataExtraAllowlist.isEmpty());

        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(GLOBAL_CLOCK));
        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:scoreboard"));
        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:custom_boss_events"));
        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:random_sequences"));
        assertTrue(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains("minecraft:stopwatches"));
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(GAME_RULES));
        assertFalse(LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.contains(WEATHER));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(GAME_RULES));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(WEATHER));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains(GLOBAL_CLOCK));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:world_border"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:ender_dragon_fight"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:raids"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:wandering_trader"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:scheduled_events"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:chunk_tickets"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:world_gen_settings"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:level_overrides"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:metadata"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:persistent_data_container"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:maps/0"));
        assertFalse(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:command_storage"));

        // The built-in M2 allowlist is 5 global + 12 per-dimension ids; three dimensions need 41 queue
        // keys. The default asynchronous queue bound must cover that whole default set.
        assertEquals(5, LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.size());
        assertEquals(12, LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.size());
        assertEquals(64, defaults.worldDataMaxPendingPublishes);
        assertTrue(defaults.worldDataMaxPendingPublishes >= LoomWorldData.DEFAULT_GLOBAL_SAVED_DATA_ALLOWLIST.size()
                + LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.size() * 3);
        assertEquals(64 * 1024 * 1024, defaults.worldDataMaxPendingBytes);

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
        extra.worldDataSaveddataExtraAllowlist = Set.of("dimension:minecraft:custom_dimension_state",
                "global:minecraft:custom_state");
        LoomWorldData.Settings settings = settings(extra);
        assertTrue(settings.savedDataEnabled());
        assertTrue(settings.savedDataDimensionAllowlist().contains("minecraft:custom_dimension_state"));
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
        Path commandStorage = path("data/minecraft/command_storage.dat");
        assertTrue(LoomWorldData.afterSavedDataWrite(global, commandStorage, "minecraft:command_storage", valid, true),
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
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:metadata"));
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("paper:level_overrides"));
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
    void parallelPublisherPublishesDistinctTargetsConcurrentlyWhileKeepingSameTargetOrdered() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        byte[] rules = nbt("rules-parallel");
        byte[] weather = nbt("weather-parallel");
        write(rulesFile, rules);
        write(weatherFile, weather);

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(rulesName, entered, release);
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            Future<Boolean> rulesFirst = callers.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rules, true));
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            assertFalse(rulesFirst.isDone(), "blocked rules publish must still be in flight");

            // A distinct target must not wait behind the blocked rules target.
            Future<Boolean> weatherResult = callers.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER, weather, true));
            assertTrue(weatherResult.get(10L, TimeUnit.SECONDS));
            assertEquals(1L, authority.record(NETHER, weatherName).receipt().getSequence());
            assertFalse(rulesFirst.isDone());

            // A second update to the same target must stay queued until the first publish completes.
            byte[] rulesSecond = nbt("rules-parallel-v2");
            Files.write(rulesFile, rulesSecond);
            Future<Boolean> rulesSecondResult = callers.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rulesSecond, true));
            Thread.sleep(250L);
            long rulesAttemptsWhileBlocked = authority.commitAttempts.stream()
                    .filter(request -> rulesName.equals(request.getName())).count();
            assertEquals(1L, rulesAttemptsWhileBlocked,
                    "same-target publishes must not overlap while the first is in flight");
            assertFalse(rulesSecondResult.isDone());

            release.countDown();
            assertTrue(rulesFirst.get(10L, TimeUnit.SECONDS));
            assertTrue(rulesSecondResult.get(10L, TimeUnit.SECONDS));
            assertEquals(2L, authority.record(NETHER, rulesName).receipt().getSequence());
            assertEquals(1L, authority.record(NETHER, weatherName).receipt().getSequence());
        } finally {
            release.countDown();
            callers.shutdownNow();
            LoomWorldData.awaitPublishQueueIdleForTests(10_000L);
        }
    }

    @Test
    void queuedFlushBarrierPreventsOtherTargetAsyncFromOvertakingBlockedFlush() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        write(rulesFile, nbt("rules-barrier"));
        write(weatherFile, nbt("weather-barrier"));

        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch firstRelease = new CountDownLatch(1);
        CountDownLatch flushEntered = new CountDownLatch(1);
        CountDownLatch flushRelease = new CountDownLatch(1);
        authority.blockNextCommit(rulesName, firstEntered, firstRelease);
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES,
                    nbt("rules-async-in-flight"), false));
            assertTrue(firstEntered.await(10L, TimeUnit.SECONDS));

            // The in-flight commit already owns the first block; arm a second one for the queued
            // flush of the same target.
            authority.blockNextCommit(rulesName, flushEntered, flushRelease);
            Future<Boolean> flush = callers.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES,
                            nbt("rules-flush-queued"), true));
            Thread.sleep(200L);
            assertFalse(flush.isDone(), "flush must wait for the in-flight publish on the same target");

            assertTrue(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER,
                    nbt("weather-async"), false));
            Thread.sleep(300L);
            assertEquals(0L, weatherCommitAttempts(weatherName),
                    "another target's async capture must not overtake a queued flush");

            firstRelease.countDown();
            assertTrue(flushEntered.await(10L, TimeUnit.SECONDS),
                    "the queued flush must publish after the earlier same-target publish");
            Thread.sleep(300L);
            assertEquals(0L, weatherCommitAttempts(weatherName),
                    "another target's async capture must wait behind the in-flight flush");

            flushRelease.countDown();
            assertTrue(flush.get(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            List<String> committed = authority.commitAttempts.stream().map(CommitWorldDataRequest::getName).toList();
            assertEquals(List.of(rulesName, rulesName, weatherName), committed,
                    "commit order must be in-flight A, queued flush A, then async B");
            assertNotNull(authority.record(NETHER, rulesName));
            assertNotNull(authority.record(NETHER, weatherName));
        } finally {
            firstRelease.countDown();
            flushRelease.countDown();
            callers.shutdownNow();
            LoomWorldData.awaitPublishQueueIdleForTests(10_000L);
        }
    }

    private long weatherCommitAttempts(String weatherName) {
        return authority.commitAttempts.stream().filter(request -> weatherName.equals(request.getName())).count();
    }

    @Test
    void inFlightPublishKeepsLaterAsyncCoalescingForLatestCapture() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        Path rulesFile = path(rulesName);
        write(rulesFile, nbt("rules-inflight"));

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(rulesName, entered, release);
        try {
            CompletableFuture<Boolean> first = LoomWorldData.submitSavedDataWrite(context, rulesFile,
                    GAME_RULES, nbt("rules-inflight-1"), false);
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            byte[] latest = nbt("rules-inflight-latest");
            CompletableFuture<Boolean> second = LoomWorldData.submitSavedDataWrite(context, rulesFile,
                    GAME_RULES, nbt("rules-inflight-2"), false);
            CompletableFuture<Boolean> third = LoomWorldData.submitSavedDataWrite(context, rulesFile,
                    GAME_RULES, latest, false);
            assertTrue(second == third,
                    "async captures queued behind an in-flight same-target publish must coalesce and share completion");
            assertFalse(second.isDone(), "the coalesced capture must wait for the in-flight publish");
            assertFalse(first.isDone());
            release.countDown();
            assertTrue(first.get(10L, TimeUnit.SECONDS));
            assertTrue(third.get(10L, TimeUnit.SECONDS));
            assertEquals(2L, authority.record(NETHER, rulesName).receipt().getSequence());
            assertArrayEquals(latest, authority.record(NETHER, rulesName).payload);
        } finally {
            release.countDown();
            LoomWorldData.awaitPublishQueueIdleForTests(10_000L);
        }
    }

    @Test
    void publishThreadsConfigurationDefaultsAndValidatesRange() {
        ShreddedPaperConfiguration.Loom defaults = new ShreddedPaperConfiguration().new Loom();
        assertEquals(4, defaults.worldDataPublishThreads);
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 1;
        assertEquals(1, settings(config).publishThreads());
        config.worldDataPublishThreads = 16;
        assertEquals(16, settings(config).publishThreads());
        config.worldDataPublishThreads = 0;
        assertThrows(IllegalArgumentException.class, () -> settings(config));
        config.worldDataPublishThreads = 17;
        assertThrows(IllegalArgumentException.class, () -> settings(config));
    }

    @Test
    void singlePublisherThreadSerializesDistinctTargets() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 1;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        write(rulesFile, nbt("rules-single"));
        write(weatherFile, nbt("weather-single"));

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(rulesName, entered, release);
        try {
            assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES,
                    nbt("rules-single-in-flight"), false));
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER,
                    nbt("weather-single-queued"), false));
            Thread.sleep(300L);
            assertEquals(0L, weatherCommitAttempts(weatherName),
                    "publishThreads=1 must not start a second target while the single worker is blocked");
            release.countDown();
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            List<String> committed = authority.commitAttempts.stream().map(CommitWorldDataRequest::getName).toList();
            assertEquals(List.of(rulesName, weatherName), committed);
            assertNotNull(authority.record(NETHER, rulesName));
            assertNotNull(authority.record(NETHER, weatherName));
        } finally {
            release.countDown();
        }
    }

    @Test
    void shrinkingPublisherThreadsDrainsQueuedCapturesAndResetClearsQueueState() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings4 = settings(config);
        LoomWorldData.SavedDataContext context4 = dimensionContext(settings4, NETHER);
        config.worldDataPublishThreads = 1;
        LoomWorldData.Settings settings1 = settings(config);
        LoomWorldData.SavedDataContext context1 = dimensionContext(settings1, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        write(rulesFile, nbt("rules-resize"));
        write(weatherFile, nbt("weather-resize"));

        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            assertTrue(LoomWorldData.afterSavedDataWrite(context4, rulesFile, GAME_RULES,
                    nbt("rules-resize-queued"), false));
            assertTrue(LoomWorldData.afterSavedDataWrite(context1, weatherFile, WEATHER,
                    nbt("weather-resize-queued"), false));
            Thread.sleep(150L);
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L),
                    "shrinking from 4 to 1 workers must keep consuming already queued captures");
            assertNotNull(authority.record(NETHER, rulesName));
            assertNotNull(authority.record(NETHER, weatherName));

            LoomWorldData.resetForTests();
            LoomWorldData.PublishQueueSnapshot snapshot = LoomWorldData.publishQueueSnapshotForTests();
            assertEquals(0, snapshot.activeWorkers());
            assertEquals(0, snapshot.inFlightPublishes());
            assertEquals(0, snapshot.inFlightFlushPublishes());
            assertEquals(0, snapshot.queuedFlushPublishes());
            assertEquals(0, snapshot.inFlightKeys());
            assertEquals(0, snapshot.pendingCaptures());
            assertEquals(0L, LoomWorldData.coalescedPublishesForTests());
            assertEquals(0L, LoomWorldData.rejectedPublishesForTests());
            assertEquals(0, LoomWorldData.maxQueuedPublishesForTests());
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(0L));
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void parallelPublisherFailureOnOneTargetDoesNotBlockDistinctTarget() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path rulesFile = path(rulesName);
        Path weatherFile = path(weatherName);
        write(rulesFile, nbt("rules-isolation"));
        write(weatherFile, nbt("weather-isolation"));

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(rulesName, entered, release);
        try {
            assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES,
                    nbt("rules-isolation-in-flight"), false));
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            authority.failCommit(Status.Code.ABORTED, false, weatherName);
            assertTrue(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER,
                    nbt("weather-isolation-failing"), false));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
            while (weatherCommitAttempts(weatherName) == 0L && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue(weatherCommitAttempts(weatherName) > 0L, "the failing target must be attempted");
            Thread.sleep(100L);
            assertNull(authority.record(NETHER, weatherName));

            release.countDown();
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            assertNotNull(authority.record(NETHER, rulesName),
                    "a failed publish on one target must not prevent another target from completing");
            assertNull(authority.record(NETHER, weatherName));

            authority.clearCommitFailure();
            assertTrue(LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER,
                    nbt("weather-isolation-retry"), true));
            assertNotNull(authority.record(NETHER, weatherName));
        } finally {
            release.countDown();
            authority.clearCommitFailure();
        }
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

    @Test
    void autosaveGlobalSaveHookSkipsPublishWhenLevelWriteFailedAndStaysInertWhenDisabled() {
        ShreddedPaperConfiguration.Loom config = config(true);
        assertFalse(LoomWorldData.afterGlobalSave(null, config, false, false),
                "a failed level.dat write must not publish the autosave level.dat");
        assertFalse(LoomWorldData.afterGlobalSave(null, config, true, false));
        assertEquals(0, authority.commitAttempts.size());
        assertEquals(0L, authority.renewCalls());
        ShreddedPaperConfiguration.Loom disabled = new ShreddedPaperConfiguration().new Loom();
        assertTrue(LoomWorldData.afterGlobalSave(null, disabled, false, false));
        assertTrue(LoomWorldData.afterGlobalSave(null, disabled, true, true));
    }
    @Test
    void overworldSavedDataIsRestoredBeforeMainReadsWorldGenSettings() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        String genName = LoomWorldData.dimensionSavedDataRelativePath(OVERWORLD, "minecraft:world_gen_settings");
        String metadataName = LoomWorldData.dimensionSavedDataRelativePath(OVERWORLD, "paper:metadata");
        byte[] genRemote = nbt("world-gen-settings");
        byte[] metadataRemote = nbt("paper-metadata");
        authority.putRemote(OVERWORLD, genName, genRemote, "node-b");
        authority.putRemote(OVERWORLD, metadataName, metadataRemote, "node-b");

        // Main restores level.dat and then the overworld dimension files before LevelStorageSource reads
        // dimensions/minecraft/overworld/data/minecraft/world_gen_settings.dat while loading level data.
        LoomWorldData.restoreOverworldSavedDataForStartup(worldRoot, config);
        Path genFile = worldRoot.resolve(genName);
        assertArrayEquals(genRemote, Files.readAllBytes(genFile));
        assertArrayEquals(metadataRemote, Files.readAllBytes(worldRoot.resolve(metadataName)));
        long version = authority.record(OVERWORLD, genName).receipt().getVersion();
        long sequence = authority.record(OVERWORLD, genName).receipt().getSequence();
        int commits = authority.commitAttempts.size();

        // PaperWorldLoader's later per-dimension restore is idempotent.
        LoomWorldData.restoreDimensionSavedData(worldRoot, OVERWORLD, config);
        assertEquals(commits, authority.commitAttempts.size());

        // The server loads these restored settings; saving the same bytes again must not create a new version.
        LoomWorldData.SavedDataContext context = dimensionContext(settings, OVERWORLD);
        assertTrue(LoomWorldData.afterSavedDataWrite(context, genFile, "minecraft:world_gen_settings", genRemote, true));
        assertEquals(version, authority.record(OVERWORLD, genName).receipt().getVersion());
        assertEquals(sequence, authority.record(OVERWORLD, genName).receipt().getSequence());
        assertEquals(commits, authority.commitAttempts.size());

        // Failover node with a stale local copy: the early restore replaces it with the authoritative remote
        // payload before Main reads it, so the reloaded settings are the remote ones and saving must not commit
        // the stale bytes as a new version.
        byte[] genRemoteV2 = nbt("world-gen-settings-v2");
        authority.putRemote(OVERWORLD, genName, genRemoteV2, "node-c");
        LoomWorldData.restoreOverworldSavedDataForStartup(worldRoot, config);
        assertArrayEquals(genRemoteV2, Files.readAllBytes(genFile));
        long versionV2 = authority.record(OVERWORLD, genName).receipt().getVersion();
        long sequenceV2 = authority.record(OVERWORLD, genName).receipt().getSequence();
        int commitsV2 = authority.commitAttempts.size();
        assertTrue(versionV2 > version);
        assertTrue(authority.record(OVERWORLD, genName).receipt().getSequence() == sequenceV2);
        assertTrue(LoomWorldData.afterSavedDataWrite(context, genFile, "minecraft:world_gen_settings", genRemoteV2, true));
        assertEquals(versionV2, authority.record(OVERWORLD, genName).receipt().getVersion());
        assertEquals(sequenceV2, authority.record(OVERWORLD, genName).receipt().getSequence());
        assertEquals(commitsV2, authority.commitAttempts.size());

        // Disabling the SavedData flag keeps the early overworld restore inert.
        authority.clearRemote();
        Files.delete(genFile);
        Files.delete(LoomWorldData.markerPathFor(genFile, genName));
        LoomWorldData.restoreOverworldSavedDataForStartup(worldRoot, config(false));
        assertFalse(Files.exists(genFile), "SavedData restore must be a no-op when the SavedData flag is disabled");
    }

    @Test
    void nonAllowlistedSavedDataUsesAtomicWritesAndPropagatesFailureWhenEnabled() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = globalContext(settings);
        Path dataFolder = worldRoot.resolve("data");
        Path parent = dataFolder.resolve("minecraft");
        SavedDataStorage storage = storage(dataFolder, context);
        boolean writable = true;
        try {
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_LOCAL_STATE_TYPE, data);
            assertTrue(storage.saveAndJoin(), "non-allowlisted SavedData must still be written locally");
            Path file = parent.resolve("custom_local_state.dat");
            assertTrue(Files.isRegularFile(file));
            assertTrue(authority.commitAttempts.isEmpty(), "non-allowlisted SavedData must not be published");

            // With the integration enabled, non-allowlisted files use the same atomic write and surface a
            // local write failure (re-mark dirty, save returns false) instead of swallowing the IOException.
            assertTrue(parent.toFile().setWritable(false), "test needs a writable parent directory");
            writable = false;
            data.value = "v2";
            data.setDirty();
            assertFalse(storage.saveAndJoin(),
                    "write failure must propagate when the SavedData integration is enabled");
            assertTrue(data.isDirty(), "a failed non-allowlisted write must keep the SavedData dirty");
            assertTrue(authority.commitAttempts.isEmpty(), "a failed local write must never publish");
        } finally {
            if (!writable) {
                parent.toFile().setWritable(true);
            }
            storage.close();
        }
    }
    @Test
    void emptyDataCompoundIsAcceptedForSavedData() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        String name = LoomWorldData.globalSavedDataRelativePath(GLOBAL_CLOCK);
        Path clock = path(name);
        byte[] empty = emptyDataNbt();
        write(clock, empty);
        assertTrue(LoomWorldData.afterSavedDataWrite(globalContext(settings), clock, GLOBAL_CLOCK, empty, true),
                "an existing but empty data compound must be accepted");
        assertArrayEquals(empty, authority.record(OVERWORLD, name).payload);
        Files.delete(clock);
        Files.delete(LoomWorldData.markerPathFor(clock, name));
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        assertArrayEquals(empty, Files.readAllBytes(clock));
    }

    @Test
    void restoreRecoversMarkerWhenCrashLeftDifferentLengthLocalPayload() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        String name = LoomWorldData.globalSavedDataRelativePath(GLOBAL_CLOCK);
        Path clock = path(name);
        byte[] v1 = nbt("v1");
        byte[] v2 = nbt("a-much-longer-second-payload-value");
        assertTrue(v1.length != v2.length, "test needs different payload lengths");
        authority.putRemote(OVERWORLD, name, v1, "node-b");
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        assertArrayEquals(v1, Files.readAllBytes(clock));
        assertEquals(v1.length, LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, name), settings, name)
                .size());

        authority.putRemote(OVERWORLD, name, v2, "node-b");
        Files.write(clock, v2); // crash window: local data replaced, marker still has v1 size/checksum
        LoomWorldData.restoreGlobalSavedData(worldRoot, config);
        assertArrayEquals(v2, Files.readAllBytes(clock));
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(clock, name),
                settings, name);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(LoomWorldData.sha256Hex(v2), marker.version().checksum());
        assertEquals(v2.length, marker.size());
        try (var files = Files.list(clock.getParent())) {
            assertFalse(files.anyMatch(path -> path.getFileName().toString().contains(".loom-quarantine-")));
        }
    }

    @Test
    void flushPublicationBypassesAsyncQueueBoundsAndIsPrioritised() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataMaxPendingPublishes = 1;
        config.worldDataMaxPendingBytes = 4096;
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
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            assertTrue(LoomWorldData.afterSavedDataWrite(context, rulesFile, GAME_RULES, rules, false));
            Future<Boolean> flush = caller.submit(
                    () -> LoomWorldData.afterSavedDataWrite(context, weatherFile, WEATHER, weather, true));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
            while (!flush.isDone() && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertFalse(flush.isDone(), "flush publication must wait for the drained queue instead of being rejected");
            Thread.sleep(200L);
            gate.countDown();
            assertTrue(flush.get(15L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertNotNull(authority.record(NETHER, rulesName));
            assertNotNull(authority.record(NETHER, weatherName));
            assertEquals(weatherName, authority.commitAttempts.get(0).getName(),
                    "flush capture should drain before older asynchronous captures");
            assertEquals(0L, LoomWorldData.rejectedPublishesForTests());
        } finally {
            gate.countDown();
            caller.shutdownNow();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void productionSaveAndJoinWaitsForLoomPublicationAndPropagatesFailure() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            authority.blockNextCommit(name, entered, release);
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            ExecutorService caller = Executors.newSingleThreadExecutor();
            try {
                Future<Boolean> result = caller.submit(storage::saveAndJoin);
                assertTrue(entered.await(10L, TimeUnit.SECONDS));
                assertFalse(result.isDone(), "production saveAndJoin must wait for Loom publication");
                release.countDown();
                assertTrue(result.get(15L, TimeUnit.SECONDS));
            } finally {
                release.countDown();
                caller.shutdownNow();
            }
            Path file = worldRoot.resolve(name);
            assertArrayEquals(Files.readAllBytes(file), authority.record(NETHER, name).payload);
            assertEquals(LoomWorldData.MarkerState.VALID,
                    LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(file, name), settings.withWorld(NETHER),
                            name).state());

            authority.failCommit(Status.Code.ABORTED, false, name);
            data.value = "v2";
            data.setDirty();
            assertFalse(storage.saveAndJoin(), "flush publication failure must propagate through saveAndJoin");
            assertTrue(data.isDirty(), "failed flush publication must re-mark the SavedData dirty");
            authority.clearCommitFailure();
            assertTrue(storage.saveAndJoin(), "the next saveAndJoin must retry and publish the dirty SavedData");
            assertArrayEquals(Files.readAllBytes(file), authority.record(NETHER, name).payload);
        } finally {
            storage.close();
        }
    }

    @Test
    void productionSaveAndJoinEnqueuesEveryTargetBeforeWaitingForPublish() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            TestSavedData weather = new TestSavedData("weather-parallel");
            TestSavedData rules = new TestSavedData("rules-parallel");
            storage.set(TEST_WEATHER_TYPE, weather);
            storage.set(TEST_GAME_RULES_TYPE, rules);
            CountDownLatch rulesEntered = new CountDownLatch(1);
            CountDownLatch rulesRelease = new CountDownLatch(1);
            authority.blockNextCommit(rulesName, rulesEntered, rulesRelease);
            ExecutorService caller = Executors.newSingleThreadExecutor();
            try {
                Future<Boolean> result = caller.submit(storage::saveAndJoin);
                assertTrue(rulesEntered.await(10L, TimeUnit.SECONDS));
                awaitCommitAttempt(authority, weatherName, 10_000L);
                assertFalse(result.isDone(), "saveAndJoin must keep waiting for the blocked rules target");
                assertEquals(1L, authority.record(NETHER, weatherName).receipt().getSequence(),
                        "weather must publish while the blocked rules target is still in flight");
                rulesRelease.countDown();
                assertTrue(result.get(15L, TimeUnit.SECONDS));
            } finally {
                rulesRelease.countDown();
                caller.shutdownNow();
            }
            assertNotNull(authority.record(NETHER, rulesName));
            assertEquals(1L, authority.record(NETHER, rulesName).receipt().getSequence());
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
        } finally {
            storage.close();
        }
    }

    @Test
    void productionSaveAndJoinFailureIsIsolatedAndRemainsDirtyForRetry() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            TestSavedData weather = new TestSavedData("weather-fail");
            TestSavedData rules = new TestSavedData("rules-ok");
            storage.set(TEST_WEATHER_TYPE, weather);
            storage.set(TEST_GAME_RULES_TYPE, rules);
            authority.failCommit(Status.Code.ABORTED, false, weatherName);
            assertFalse(storage.saveAndJoin(), "one failed target must fail the flush cycle");
            assertTrue(weather.isDirty(), "failed target must be re-marked dirty");
            assertFalse(rules.isDirty(), "healthy target must remain clean after a peer failure");
            assertNotNull(authority.record(NETHER, rulesName), "healthy target must still publish");
            authority.clearCommitFailure();
            assertTrue(storage.saveAndJoin(), "next flush must retry the failed target");
            assertNotNull(authority.record(NETHER, weatherName));
        } finally {
            authority.clearCommitFailure();
            storage.close();
        }
    }

    @Test
    void savedDataFlushAwaitHasShortHardCapAndLateFutureIsNotCancelled() {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        long started = System.nanoTime();
        assertFalse(LoomWorldData.awaitSavedDataPublishes(context, List.of(pending)),
                "a never-completing publication must time out instead of blocking the save thread for minutes");
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue(elapsedMillis >= 3_000L && elapsedMillis < 9_000L, "unexpected flush await timeout: " + elapsedMillis + "ms");
        assertFalse(pending.isCancelled(), "late futures must not be cancelled");
        pending.complete(true);
        assertTrue(pending.isDone());
    }

    @Test
    void productionAsyncPublishFailureRedirtiesAndNextFlushRetries() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            authority.failCommit(Status.Code.UNAVAILABLE, false, name);
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            assertTrue(storage.scheduleSave().join());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
            while (!data.isDirty() && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertTrue(data.isDirty(), "async publish failure must re-dirty the SavedData");
            assertFalse(Files.exists(LoomWorldData.markerPathFor(worldRoot.resolve(name), name)));
            assertTrue(authority.commitAttempts.size() >= 1);
            authority.clearCommitFailure();
            assertTrue(storage.saveAndJoin(), "flush must re-publish dirty data after an async failure");
            assertArrayEquals(Files.readAllBytes(worldRoot.resolve(name)), authority.record(NETHER, name).payload);
            assertEquals(1L, authority.record(NETHER, name).receipt().getSequence());
        } finally {
            storage.close();
        }
    }

    @Test
    void productionSaveAndJoinWaitsForInFlightAsyncPublication() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            authority.blockNextCommit(name, entered, release);
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            assertTrue(storage.scheduleSave().join());
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            Future<Boolean> flush = caller.submit(storage::saveAndJoin);
            Thread.sleep(200L);
            assertFalse(flush.isDone(), "saveAndJoin must wait for an in-flight async publication");
            release.countDown();
            assertTrue(flush.get(15L, TimeUnit.SECONDS));
            assertArrayEquals(Files.readAllBytes(worldRoot.resolve(name)), authority.record(NETHER, name).payload);
        } finally {
            release.countDown();
            caller.shutdownNow();
            storage.close();
        }
    }

    @Test
    void flushWaitsForScheduledAsyncWriteCycleBeforeReturning() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        CountDownLatch writeEntered = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        CountDownLatch commitEntered = new CountDownLatch(1);
        CountDownLatch releaseCommit = new CountDownLatch(1);
        SavedDataStorage.loomTestWriteHook = path -> {
            writeEntered.countDown();
            try {
                releaseWrite.await(10L, TimeUnit.SECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
        };
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            authority.blockNextCommit(name, commitEntered, releaseCommit);
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            CompletableFuture<Boolean> scheduled = storage.scheduleSave();
            assertTrue(writeEntered.await(10L, TimeUnit.SECONDS), "async save cycle must reach the local write");
            Future<Boolean> flush = caller.submit(storage::saveAndJoin);
            Thread.sleep(200L);
            assertFalse(flush.isDone(),
                    "saveAndJoin must wait for a scheduled async cycle that has not written or published yet");
            releaseWrite.countDown();
            assertTrue(commitEntered.await(10L, TimeUnit.SECONDS),
                    "the scheduled cycle must publish after its local write");
            assertFalse(flush.isDone(), "saveAndJoin must wait for the scheduled cycle's publication");
            releaseCommit.countDown();
            assertTrue(flush.get(15L, TimeUnit.SECONDS));
            assertTrue(scheduled.join());
            assertArrayEquals(Files.readAllBytes(worldRoot.resolve(name)), authority.record(NETHER, name).payload);
        } finally {
            SavedDataStorage.loomTestWriteHook = null;
            releaseWrite.countDown();
            releaseCommit.countDown();
            caller.shutdownNow();
            storage.close();
        }
    }

    @Test
    void workerThreadAsyncPublishFailureIsRetriedByNextSaveCycle() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            authority.failCommit(Status.Code.UNAVAILABLE, false, name);
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            assertTrue(storage.scheduleSave().join());
            // The worker fails the async publication after scheduleSave already completed. This test never
            // reads SavedData#isDirty from its own thread: the next save cycle itself must observe the
            // worker-thread failure (published under the storage lock) and retry the dirty data.
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            Path file = worldRoot.resolve(name);
            assertFalse(Files.exists(LoomWorldData.markerPathFor(file, name)));
            authority.clearCommitFailure();
            assertTrue(storage.saveAndJoin(), "the next save cycle must re-publish after a worker-thread failure");
            assertArrayEquals(Files.readAllBytes(file), authority.record(NETHER, name).payload);
            assertEquals(LoomWorldData.MarkerState.VALID,
                    LoomWorldData.inspectMarker(LoomWorldData.markerPathFor(file, name), settings.withWorld(NETHER),
                            name).state());
        } finally {
            storage.close();
        }
    }
    @Test
    void adjacentScheduleSaveCyclesAreSerialisedInEnabledAndDisabledModes() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        SavedDataStorage.loomTestWriteHook = path -> {
            int current = active.incrementAndGet();
            maxActive.accumulateAndGet(current, Math::max);
            try {
                Thread.sleep(150L);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
            active.decrementAndGet();
        };
        try {
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            CompletableFuture<Boolean> first = storage.scheduleSave();
            data.value = "v2";
            data.setDirty();
            CompletableFuture<Boolean> second = storage.scheduleSave();
            assertTrue(first.join());
            assertTrue(second.join());
            assertEquals(1, maxActive.get(), "adjacent save cycles must not write the same storage concurrently");
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            Path file = worldRoot.resolve(name);
            assertNotNull(authority.record(NETHER, name));
            assertArrayEquals(Files.readAllBytes(file), authority.record(NETHER, name).payload,
                    "the final local file must not be overwritten by an older save cycle");
        } finally {
            SavedDataStorage.loomTestWriteHook = null;
            storage.close();
        }

        // Same serialisation guarantee on the legacy (integration disabled) path.
        active.set(0);
        maxActive.set(0);
        Path legacyDataFolder = worldRoot.resolve("legacy-data");
        SavedDataStorage legacy = storage(legacyDataFolder, null);
        SavedDataStorage.loomTestWriteHook = path -> {
            int current = active.incrementAndGet();
            maxActive.accumulateAndGet(current, Math::max);
            try {
                Thread.sleep(150L);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
            active.decrementAndGet();
        };
        try {
            TestSavedData data = new TestSavedData("v1");
            legacy.set(TEST_WEATHER_TYPE, data);
            CompletableFuture<Boolean> first = legacy.scheduleSave();
            data.value = "v2";
            data.setDirty();
            CompletableFuture<Boolean> second = legacy.scheduleSave();
            assertTrue(first.join());
            assertTrue(second.join());
            assertEquals(1, maxActive.get(), "legacy writes must also be serialized per storage");
            assertTrue(Files.isRegularFile(legacyDataFolder.resolve("minecraft/weather.dat")));
        } finally {
            SavedDataStorage.loomTestWriteHook = null;
            legacy.close();
        }
    }

    @Test
    void disabledStoragePreservesLegacySwallowAndReturnBehavior() throws Exception {
        Path blocked = worldRoot.resolve("blocked-data");
        Files.writeString(blocked, "regular-file-not-a-directory");
        SavedDataStorage storage = storage(blocked, null);
        try {
            TestSavedData data = new TestSavedData("v1");
            storage.set(TEST_WEATHER_TYPE, data);
            assertTrue(storage.saveAndJoin(), "disabled integration keeps legacy swallowed-write success");
            assertTrue(Files.isRegularFile(blocked));
        } finally {
            storage.close();
        }
    }

    @Test
    void shutdownDropsCapturesAcrossWorldsAndClosesKeepers() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext global = globalContext(settings);
        LoomWorldData.SavedDataContext dimension = dimensionContext(settings, NETHER);
        String clockName = LoomWorldData.globalSavedDataRelativePath(GLOBAL_CLOCK);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        byte[] clock = nbt("clock");
        byte[] rules = nbt("rules");
        Path clockFile = path(clockName);
        Path rulesFile = path(rulesName);
        write(clockFile, clock);
        write(rulesFile, rules);
        // Create keepers for both world keys before shutdown.
        assertTrue(LoomWorldData.afterSavedDataWrite(global, clockFile, GLOBAL_CLOCK, clock, true));
        assertTrue(LoomWorldData.afterSavedDataWrite(dimension, rulesFile, GAME_RULES, rules, true));
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            byte[] clock2 = nbt("clock2");
            byte[] rules2 = nbt("rules2");
            CompletableFuture<Boolean> globalCapture = LoomWorldData.submitSavedDataWrite(global, clockFile,
                    GLOBAL_CLOCK, clock2, false);
            CompletableFuture<Boolean> dimensionCapture = LoomWorldData.submitSavedDataWrite(dimension, rulesFile,
                    GAME_RULES, rules2, false);
            assertFalse(globalCapture.isDone());
            assertFalse(dimensionCapture.isDone());
            LoomWorldData.shutdown();
            LoomWorldData.shutdown();
            assertTrue(globalCapture.isDone());
            assertFalse(globalCapture.get(1L, TimeUnit.SECONDS));
            assertTrue(dimensionCapture.isDone());
            assertFalse(dimensionCapture.get(1L, TimeUnit.SECONDS));
            assertFalse(LoomWorldData.submitSavedDataWrite(global, clockFile, GLOBAL_CLOCK, clock2, false)
                    .get(1L, TimeUnit.SECONDS), "submissions after shutdown must fail closed");
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void leaseKeeperReusesValidCurrentWithoutAdditionalRpc() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, java.time.Clock.systemUTC(), false);
        try {
            Lease first = keeper.ensureFresh();
            assertEquals(7L, first.epoch());
            long acquired = authority.acquiredRegions.size();
            long renews = authority.renewCalls();
            for (int i = 0; i < 4; i++) {
                assertEquals(first.epoch(), keeper.ensureFresh().epoch());
            }
            assertEquals(acquired, authority.acquiredRegions.size(),
                    "a fresh local lease must not re-acquire on every operation");
            assertEquals(renews, authority.renewCalls(),
                    "a fresh local lease must not re-renew on every operation");
        } finally {
            keeper.close();
        }
    }

    @Test
    void leaseKeeperTransientFailuresPreserveValidCurrentLease() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.leaseDurationMillis = 60000;
        config.renewalIntervalMillis = 1000;
        config.renewalMarginMillis = 5000;
        LoomWorldData.Settings settings = settings(config);
        java.time.Clock nearExpiry = java.time.Clock.fixed(
                java.time.Instant.now().plusMillis(56000L), java.time.ZoneOffset.UTC);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, nearExpiry, false);
        try {
            Lease lease = keeper.ensureFresh();
            assertEquals(7L, lease.epoch());
            assertNotNull(keeper.current());
            long acquired = authority.acquiredRegions.size();
            long renews = authority.renewCalls();
            authority.failRenew(Status.Code.UNAVAILABLE);
            assertThrows(StatusRuntimeException.class, keeper::ensureFresh);
            assertNotNull(keeper.current(), "transient renew failure must preserve a valid current lease");
            assertEquals(0L, keeper.lostCountForTests());
            assertEquals(acquired, authority.acquiredRegions.size(),
                    "a near-expiry refresh must renew, not acquire again");
            assertTrue(authority.renewCalls() > renews, "a near-expiry ensureFresh must call renew");
            authority.clearRenewFailure();
            assertNotNull(keeper.ensureFresh());
            assertEquals(acquired, authority.acquiredRegions.size(),
                    "renewal must not add another acquire");
        } finally {
            keeper.close();
        }

        // With no cached lease, an acquire failure must still fail closed and clear the current grant.
        LoomWorldDataLeaseKeeper fresh = new LoomWorldDataLeaseKeeper(settings, nearExpiry, false);
        try {
            authority.failAcquire(Status.Code.UNAVAILABLE);
            assertThrows(StatusRuntimeException.class, fresh::ensureFresh);
            assertNull(fresh.current());
            assertEquals(1L, fresh.lostCountForTests());
            authority.clearAcquireFailure();
            assertNotNull(fresh.ensureFresh());
        } finally {
            fresh.close();
        }
    }

    @Test
    void fourConcurrentSavedDataPublishesUseCachedLeaseAndOverlapCommits() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.worldDataPublishThreads = 4;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        authority.setLeaseDelayMillis(150L);
        authority.setCommitDelayMillis(100L);
        String[] ids = {GAME_RULES, WEATHER, "minecraft:raids", "minecraft:world_clocks"};
        ExecutorService callers = Executors.newFixedThreadPool(4);
        try {
            java.util.List<Future<Boolean>> results = new java.util.ArrayList<>();
            java.util.List<String> names = new java.util.ArrayList<>();
            for (String id : ids) {
                String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, id);
                Path file = path(name);
                byte[] payload = nbt("parallel-" + id);
                write(file, payload);
                names.add(name);
                results.add(callers.submit(
                        () -> LoomWorldData.afterSavedDataWrite(context, file, id, payload, true)));
            }
            for (Future<Boolean> result : results) {
                assertTrue(result.get(15L, TimeUnit.SECONDS));
            }
            assertTrue(authority.maxCommitInFlight() >= 2,
                    "four saved-data publishers with a fresh lease must overlap commits, max="
                            + authority.maxCommitInFlight());
            for (String name : names) {
                assertNotNull(authority.record(NETHER, name));
            }
        } finally {
            callers.shutdownNow();
            LoomWorldData.awaitPublishQueueIdleForTests(10_000L);
        }
    }

    @Test
    void leaseKeeperHeartbeatHonoursConfiguredSubHundredMillisecondInterval() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        config.leaseDurationMillis = 1000;
        config.renewalIntervalMillis = 20;
        config.renewalMarginMillis = 50;
        LoomWorldData.Settings settings = settings(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, java.time.Clock.systemUTC(), true);
        try {
            assertNotNull(keeper.ensureFresh());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
            while (authority.renewCalls() < 2L && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue(authority.renewCalls() >= 2L,
                    "heartbeat must renew at the configured sub-100ms interval before expiry");
            assertEquals(0L, keeper.lostCountForTests());
            assertNotNull(keeper.current());
        } finally {
            keeper.close();
        }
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

    @Test
    void saveAndJoinBoundsAsyncPendingWaitAndNextCycleResolvesLateCompletion() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            TestSavedData data = new TestSavedData("async-pending-timeout");
            storage.set(TEST_WEATHER_TYPE, data);
            authority.blockNextCommit(name, entered, release);
            CompletableFuture<Boolean> scheduled = storage.scheduleSave();
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            long started = System.nanoTime();
            assertFalse(storage.saveAndJoin(), "saveAndJoin must not wait indefinitely for async pending publishes");
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue(elapsed >= 3_000L && elapsed < 9_000L, "unexpected async pending await: " + elapsed + "ms");
            assertTrue(data.isDirty(), "timed-out async target must be re-marked dirty");
            release.countDown();
            assertTrue(scheduled.get(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            assertTrue(storage.saveAndJoin(), "next cycle must resolve the late async completion");
            assertNotNull(authority.record(NETHER, name));
        } finally {
            release.countDown();
            storage.close();
        }
    }

    @Test
    void saveAndJoinFlushTimeoutLeavesTargetDirtyAndLateSuccessResolvesNextCycle() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String name = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            TestSavedData data = new TestSavedData("flush-timeout-late-success");
            storage.set(TEST_WEATHER_TYPE, data);
            authority.blockNextCommit(name, entered, release);
            long started = System.nanoTime();
            assertFalse(storage.saveAndJoin(), "flush must return false on the short hard timeout");
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue(elapsed >= 3_000L && elapsed < 9_000L, "unexpected flush await: " + elapsed + "ms");
            assertTrue(data.isDirty(), "timed-out flush target must be re-marked dirty");
            release.countDown();
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
            assertTrue(storage.saveAndJoin(), "next cycle must resolve late success without a double write");
            assertNotNull(authority.record(NETHER, name));
            assertArrayEquals(Files.readAllBytes(worldRoot.resolve(name)), authority.record(NETHER, name).payload);
        } finally {
            release.countDown();
            storage.close();
        }
    }

    @Test
    void localWriteFailureClearsFlushPublishesForNextCycle() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(true);
        LoomWorldData.Settings settings = settings(config);
        LoomWorldData.SavedDataContext context = dimensionContext(settings, NETHER);
        String weatherName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, WEATHER);
        String rulesName = LoomWorldData.dimensionSavedDataRelativePath(NETHER, GAME_RULES);
        Path dataFolder = worldRoot.resolve("dimensions/minecraft/the_nether/data");
        SavedDataStorage storage = storage(dataFolder, context);
        try {
            TestSavedData weather = new TestSavedData("weather-local-ok");
            TestSavedData rules = new TestSavedData("rules-local-fail");
            storage.set(TEST_WEATHER_TYPE, weather);
            storage.set(TEST_GAME_RULES_TYPE, rules);
            SavedDataStorage.loomTestWriteHook = path -> {
                if (path.toString().endsWith("game_rules.dat")) {
                    throw new RuntimeException("injected local write failure");
                }
            };
            try {
                assertFalse(storage.saveAndJoin(), "local write exception must fail the cycle");
            } finally {
                SavedDataStorage.loomTestWriteHook = null;
            }
            assertTrue(rules.isDirty(), "failed local target must remain dirty");
            assertFalse(weather.isDirty(), "healthy local/publish target must remain clean");
            assertTrue(storage.saveAndJoin(), "next cycle must not inherit stale flush futures");
            assertNotNull(authority.record(NETHER, weatherName));
            assertNotNull(authority.record(NETHER, rulesName));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(10_000L));
        } finally {
            SavedDataStorage.loomTestWriteHook = null;
            storage.close();
        }
    }

    private static void awaitCommitAttempt(MultiWorldAuthority authority, String name, long timeoutMillis)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            if (authority.commitAttempts.stream().anyMatch(request -> name.equals(request.getName()))) {
                return;
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("commit attempt not observed for " + name);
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
        private final AtomicLong renewCalls = new AtomicLong();
        private final AtomicInteger commitInFlight = new AtomicInteger();
        private final AtomicInteger maxCommitInFlight = new AtomicInteger();
        private volatile long leaseDelayMillis;
        private volatile long commitDelayMillis;
        private final Object lock = new Object();
        private volatile Status.Code acquireFailure;
        private volatile Status.Code renewFailure;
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

        long renewCalls() {
            return this.renewCalls.get();
        }

        int maxCommitInFlight() {
            return this.maxCommitInFlight.get();
        }

        void setLeaseDelayMillis(long millis) {
            this.leaseDelayMillis = millis;
        }

        void setCommitDelayMillis(long millis) {
            this.commitDelayMillis = millis;
        }

        void failAcquire(Status.Code code) {
            this.acquireFailure = code;
        }

        void clearAcquireFailure() {
            this.acquireFailure = null;
        }

        void failRenew(Status.Code code) {
            this.renewFailure = code;
        }

        void clearRenewFailure() {
            this.renewFailure = null;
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

        private static void sleepForTest(long millis) {
            if (millis <= 0L) {
                return;
            }
            try {
                Thread.sleep(millis);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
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
                if (acquireFailure != null) {
                    observer.onError(Status.fromCode(acquireFailure).withDescription("injected acquire failure")
                            .asRuntimeException());
                    return;
                }
                sleepForTest(leaseDelayMillis);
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
                renewCalls.incrementAndGet();
                if (renewFailure != null) {
                    observer.onError(Status.fromCode(renewFailure).withDescription("injected renew failure")
                            .asRuntimeException());
                    return;
                }
                sleepForTest(leaseDelayMillis);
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
                final int inFlight = commitInFlight.incrementAndGet();
                maxCommitInFlight.accumulateAndGet(inFlight, Math::max);
                try {
                    commitWorldDataInner(request, observer);
                } finally {
                    commitInFlight.decrementAndGet();
                }
            }

            private void commitWorldDataInner(CommitWorldDataRequest request,
                                             StreamObserver<WorldDataReceipt> observer) {
                commitAttempts.add(request);
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner or stale epoch")
                            .asRuntimeException());
                    return;
                }
                sleepForTest(commitDelayMillis);
                Record result = null;
                Status.Code failure = null;
                boolean failureAfterApply = false;
                CountDownLatch blockEntered = null;
                CountDownLatch blockRelease = null;
                synchronized (lock) {
                    if (commitEntered != null && request.getName().equals(blockedCommitName)) {
                        blockEntered = commitEntered;
                        blockRelease = commitRelease;
                        commitEntered = null;
                        commitRelease = null;
                        blockedCommitName = null;
                    }
                }
                if (blockEntered != null) {
                    blockEntered.countDown();
                    try {
                        if (!blockRelease.await(15L, TimeUnit.SECONDS)) {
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
