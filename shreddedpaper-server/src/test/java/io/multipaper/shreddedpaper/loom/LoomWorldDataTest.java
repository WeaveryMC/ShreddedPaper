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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CompletableFuture;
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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldDataTest {
    private static final String WORLD = "minecraft:overworld";
    private static final String NAME = "level.dat";

    @TempDir
    Path temporary;

    private FakeAuthority authority;

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @BeforeEach
    void startAuthority() throws IOException {
        LoomWorldData.resetForTests();
        authority = new FakeAuthority();
    }

    @AfterEach
    void stopAuthority() throws Exception {
        LoomWorldData.resetForTests();
        if (authority != null) {
            authority.close();
        }
    }

    private ShreddedPaperConfiguration.Loom config(boolean fallback) {
        ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.worldDataEnabled = true;
        config.worldDataWorld = WORLD;
        config.nodeId = "node-a";
        config.sidecarAddress = authority.address();
        config.leaseDurationMillis = 30000;
        config.rpcTimeoutMillis = 10_000;
        config.worldDataRestoreFallbackEnabled = fallback;
        return config;
    }

    private LoomWorldData.Settings settings(boolean fallback) {
        return LoomWorldData.Settings.from(config(fallback));
    }

    private Path levelFile() {
        return temporary.resolve(NAME);
    }

    @Test
    void configurationDefaultsAndDisabledHooksAreNoOps() throws Exception {
        ShreddedPaperConfiguration.Loom defaults = new ShreddedPaperConfiguration().new Loom();
        assertFalse(defaults.worldDataEnabled);
        assertFalse(defaults.worldDataRestoreFallbackEnabled);
        assertEquals(WORLD, defaults.worldDataWorld);

        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(levelFile(), defaults));
        assertTrue(LoomWorldData.afterSaveAll(null, defaults, true));
        assertTrue(LoomWorldData.afterSaveAll(null, defaults, false));
        assertFalse(Files.exists(levelFile()));

        ShreddedPaperConfiguration.Loom invalid = new ShreddedPaperConfiguration().new Loom();
        invalid.worldDataEnabled = true;
        invalid.worldDataRestoreFallbackEnabled = true;
        assertFalse(LoomWorldData.afterSaveAll(null, invalid, true));
        assertThrows(IllegalArgumentException.class,
                () -> LoomWorldData.restoreBeforeWorldLoad(levelFile(), invalid));
    }

    @Test
    void publishesLevelDataAndSkipsUnchangedContent() throws Exception {
        Path level = levelFile();
        byte[] first = "level-v1".getBytes(StandardCharsets.UTF_8);
        Files.write(level, first);
        LoomWorldData.Settings settings = settings(false);

        assertTrue(LoomWorldData.publishLevelData(level, first, settings));
        assertEquals(1, authority.appliedCommits.get());
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(1L, marker.version().version());
        assertEquals(1L, marker.version().sequence());
        assertEquals(LoomWorldData.sha256Hex(first), marker.version().checksum());
        assertEquals("node-a", marker.version().writerNodeId());
        assertArrayEquals(first, authority.record(NAME).payload);

        assertTrue(LoomWorldData.publishLevelData(level, first, settings));
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1, authority.commitAttempts.size());

        byte[] second = "level-v2".getBytes(StandardCharsets.UTF_8);
        Files.write(level, second);
        assertTrue(LoomWorldData.publishLevelData(level, second, settings));
        assertEquals(2, authority.appliedCommits.get());
        LoomWorldData.MarkerCheck updated = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(2L, updated.version().version());
        assertEquals(2L, updated.version().sequence());
        assertEquals(LoomWorldData.sha256Hex(second), updated.version().checksum());
        assertArrayEquals(second, authority.record(NAME).payload);
    }

    @Test
    void publishConflictFailsClosedAndPreservesMarkersAndRemote() throws Exception {
        Path level = levelFile();
        byte[] local = "level-local-v1".getBytes(StandardCharsets.UTF_8);
        Files.write(level, local);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, local, settings));
        assertEquals(1L, authority.record(NAME).receipt.getVersion());

        byte[] other = "level-other-node".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, other, "node-b");
        byte[] newer = "level-local-v2".getBytes(StandardCharsets.UTF_8);
        Files.write(level, newer);
        assertFalse(LoomWorldData.publishLevelData(level, newer, settings));

        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(1L, marker.version().version());
        assertEquals(LoomWorldData.sha256Hex(local), marker.version().checksum());
        assertEquals(2L, authority.record(NAME).receipt.getVersion());
        assertEquals("node-b", authority.record(NAME).receipt.getWriterNodeId());
        assertArrayEquals(other, authority.record(NAME).payload);
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1, authority.commitAttempts.size());
    }

    @Test
    void publishUnconfirmedRetriesSameOperationAndPayload() throws Exception {
        Path level = levelFile();
        byte[] payload = "level-unconfirmed".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        LoomWorldData.Settings settings = settings(false);
        authority.failCommit(Status.Code.UNAVAILABLE, false);

        assertFalse(LoomWorldData.publishLevelData(level, payload, settings));
        assertEquals(LoomWorldData.MarkerState.ABSENT,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());
        assertTrue(authority.record(NAME) == null);
        assertEquals(1, authority.commitAttempts.size());
        CommitWorldDataRequest first = authority.commitAttempts.get(0);
        UUID firstOperation = uuid(first.getOperationId());

        authority.clearCommitFailure();
        assertTrue(LoomWorldData.publishLevelData(level, payload, settings));
        assertEquals(2, authority.commitAttempts.size());
        CommitWorldDataRequest retry = authority.commitAttempts.get(1);
        assertEquals(firstOperation, uuid(retry.getOperationId()));
        assertEquals(first.getPreviousSequence(), retry.getPreviousSequence());
        assertArrayEquals(payload, retry.getPayload().toByteArray());
        assertEquals(1, authority.appliedCommits.get());
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(1L, marker.version().version());
        assertEquals(1L, marker.version().sequence());
    }

    @Test
    void publishUnconfirmedAppliedResolvesByReadingWithoutDuplicateCommit() throws Exception {
        Path level = levelFile();
        byte[] payload = "level-unconfirmed-applied".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        LoomWorldData.Settings settings = settings(false);
        authority.failCommit(Status.Code.DEADLINE_EXCEEDED, true);

        assertFalse(LoomWorldData.publishLevelData(level, payload, settings));
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1, authority.commitAttempts.size());
        assertEquals(LoomWorldData.MarkerState.ABSENT,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());

        authority.clearCommitFailure();
        assertTrue(LoomWorldData.publishLevelData(level, payload, settings));
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1, authority.commitAttempts.size());
        assertEquals(1L, authority.record(NAME).receipt.getVersion());
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(1L, marker.version().version());
    }

    @Test
    void publishTimeoutBeforeCommitWithExistingHeadRetriesSameOperation() throws Exception {
        Path level = levelFile();
        byte[] confirmed = "level-confirmed-v1".getBytes(StandardCharsets.UTF_8);
        byte[] unpublished = "level-unpublished-v2".getBytes(StandardCharsets.UTF_8);
        Files.write(level, confirmed);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, confirmed, settings));
        assertEquals(1, authority.appliedCommits.get());

        Files.write(level, unpublished);
        authority.failCommit(Status.Code.DEADLINE_EXCEEDED, false);
        assertFalse(LoomWorldData.publishLevelData(level, unpublished, settings));
        assertEquals(2, authority.commitAttempts.size());
        CommitWorldDataRequest timedOut = authority.commitAttempts.get(1);
        UUID operation = uuid(timedOut.getOperationId());
        assertEquals(1L, timedOut.getPreviousSequence());
        assertEquals(1L, authority.record(NAME).receipt.getSequence(),
                "the injected timeout must leave the durable head at previousSequence");
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());

        authority.clearCommitFailure();
        assertTrue(LoomWorldData.publishLevelData(level, unpublished, settings),
                "the same save must retry the pending operation instead of failing forever");
        assertEquals(3, authority.commitAttempts.size());
        CommitWorldDataRequest retry = authority.commitAttempts.get(2);
        assertEquals(operation, uuid(retry.getOperationId()));
        assertEquals(timedOut.getPreviousSequence(), retry.getPreviousSequence());
        assertArrayEquals(unpublished, retry.getPayload().toByteArray());
        assertEquals(2, authority.appliedCommits.get(), "the retry must apply the pending operation only once");
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(2L, marker.version().version());
        assertEquals(2L, marker.version().sequence());
        assertEquals(LoomWorldData.sha256Hex(unpublished), marker.version().checksum());

        assertTrue(LoomWorldData.publishLevelData(level, unpublished, settings));
        assertEquals(3, authority.commitAttempts.size(), "an already-current save must not commit again");
        assertEquals(2, authority.appliedCommits.get());
    }

    @Test
    void publishTimeoutAfterCommitWithExistingHeadResolvesWithoutDuplicateCommit() throws Exception {
        Path level = levelFile();
        byte[] confirmed = "level-confirmed-v1".getBytes(StandardCharsets.UTF_8);
        byte[] unpublished = "level-unpublished-v2".getBytes(StandardCharsets.UTF_8);
        Files.write(level, confirmed);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, confirmed, settings));
        assertEquals(1, authority.appliedCommits.get());

        Files.write(level, unpublished);
        authority.failCommit(Status.Code.DEADLINE_EXCEEDED, true);
        assertFalse(LoomWorldData.publishLevelData(level, unpublished, settings));
        assertEquals(2, authority.commitAttempts.size());
        assertEquals(2, authority.appliedCommits.get());
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());

        authority.clearCommitFailure();
        assertTrue(LoomWorldData.publishLevelData(level, unpublished, settings));
        assertEquals(2, authority.commitAttempts.size(),
                "an already-applied pending operation must resolve by reading, not recommit");
        assertEquals(2, authority.appliedCommits.get());
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(2L, marker.version().version());
        assertEquals(2L, marker.version().sequence());
        assertEquals(LoomWorldData.sha256Hex(unpublished), marker.version().checksum());
    }

    @Test
    void restoreOfflineSidecarCanFallbackOnlyWhenEnabled() throws Exception {
        Path level = levelFile();
        byte[] payload = "offline-level".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, payload, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        final int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        ShreddedPaperConfiguration.Loom offline = config(false);
        offline.sidecarAddress = "127.0.0.1:" + closedPort;
        offline.rpcTimeoutMillis = 1000;
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, offline));
        assertArrayEquals(payload, Files.readAllBytes(level));
        ShreddedPaperConfiguration.Loom offlineFallback = config(true);
        offlineFallback.sidecarAddress = "127.0.0.1:" + closedPort;
        offlineFallback.rpcTimeoutMillis = 1000;
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, offlineFallback));
        assertArrayEquals(payload, Files.readAllBytes(level));
    }

    @Test
    void restoreRemoteLevelDataAtomicallyAndPreservesOldFile() throws Exception {
        Path level = levelFile();
        byte[] oldLevel = "old-level".getBytes(StandardCharsets.UTF_8);
        byte[] newLevel = "new-level".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, oldLevel, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        assertArrayEquals(oldLevel, Files.readAllBytes(level));
        assertFalse(Files.exists(temporary.resolve("level.dat_old")));
        LoomWorldData.Settings settings = settings(false);
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());

        authority.putRemote(NAME, newLevel, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        assertArrayEquals(newLevel, Files.readAllBytes(level));
        assertArrayEquals(oldLevel, Files.readAllBytes(temporary.resolve("level.dat_old")));
        LoomWorldData.MarkerCheck marker = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(LoomWorldData.MarkerState.VALID, marker.state());
        assertEquals(2L, marker.version().version());
        assertEquals(LoomWorldData.sha256Hex(newLevel), marker.version().checksum());
        try (var files = Files.list(temporary)) {
            assertTrue(files.noneMatch(path -> path.getFileName().toString().endsWith(".tmp")));
        }
    }

    @Test
    void restoreSkipsConsistentAppliedVersion() throws Exception {
        Path level = levelFile();
        byte[] payload = "consistent-level".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, payload, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        FileTime sentinel = FileTime.fromMillis(1234567890000L);
        Files.setLastModifiedTime(level, sentinel);
        LoomWorldData.Settings settings = settings(false);
        LoomWorldData.MarkerCheck before = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);

        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertEquals(sentinel, Files.getLastModifiedTime(level));
        assertFalse(Files.exists(temporary.resolve("level.dat_old")));
        assertEquals(before.version(), LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());
    }

    @Test
    void restoreLocalAheadFailsClosedAndUnpublishedLocalRecovers() throws Exception {
        Path level = levelFile();
        byte[] payload = "level-one".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, payload, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        LoomWorldData.Settings settings = settings(false);
        String checksum = LoomWorldData.sha256Hex(payload);
        LoomWorldData.DataVersion markerV1 = new LoomWorldData.DataVersion(1L, 1L, checksum, 7L, "node-b");

        LoomWorldData.writeMarker(LoomWorldData.markerPath(level), settings,
                new LoomWorldData.DataVersion(99L, 1L, checksum, 7L, "node-b"));
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());
        assertArrayEquals(payload, Files.readAllBytes(level));

        LoomWorldData.writeMarker(LoomWorldData.markerPath(level), settings, markerV1);
        byte[] corrupt = "corrupt-local-level".getBytes(StandardCharsets.UTF_8);
        Files.write(level, corrupt);
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertEquals(markerV1, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());
        Path quarantine = null;
        try (var files = Files.list(temporary)) {
            quarantine = files.filter(path -> path.getFileName().toString().startsWith("level.dat.loom-quarantine-"))
                    .findFirst().orElse(null);
        }
        assertNotNull(quarantine, "divergent local level.dat must be preserved before confirmed remote is restored");
        assertArrayEquals(corrupt, Files.readAllBytes(quarantine));

        Files.write(level, payload);
        byte[] conflicting = "same-version-different-payload".getBytes(StandardCharsets.UTF_8);
        authority.replaceRemoteSameVersion(NAME, conflicting);
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertEquals(markerV1, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());
    }

    @Test
    void restoreRecoversUnpublishedLocalAfterFailedSaveAndQuarantinesIt() throws Exception {
        Path level = levelFile();
        byte[] confirmed = "level-confirmed".getBytes(StandardCharsets.UTF_8);
        byte[] unpublished = "level-written-by-failed-save".getBytes(StandardCharsets.UTF_8);
        Files.write(level, confirmed);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, confirmed, settings));

        Files.write(level, unpublished);
        assertFalse(LoomWorldData.afterSaveAll(level, config(false), true, false));
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());
        assertArrayEquals(unpublished, Files.readAllBytes(level));

        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertArrayEquals(confirmed, Files.readAllBytes(level), "confirmed remote must win after a failed save");
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());
        assertArrayEquals(confirmed, authority.record(NAME).payload);
        Path quarantine = null;
        try (var files = Files.list(temporary)) {
            quarantine = files.filter(path -> path.getFileName().toString().startsWith("level.dat.loom-quarantine-"))
                    .findFirst().orElse(null);
        }
        assertNotNull(quarantine, "the failed-save local copy must be quarantined, not silently deleted");
        assertArrayEquals(unpublished, Files.readAllBytes(quarantine));

        byte[] partial = "partial".getBytes(StandardCharsets.UTF_8);
        Files.write(level, partial);
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertArrayEquals(confirmed, Files.readAllBytes(level));
    }

    @Test
    void restartAfterTimeoutRecoversConfirmedRemoteAndQuarantinesUnconfirmedLocal() throws Exception {
        Path level = levelFile();
        byte[] confirmed = "level-confirmed-v1".getBytes(StandardCharsets.UTF_8);
        byte[] unconfirmed = "level-unconfirmed-v2".getBytes(StandardCharsets.UTF_8);
        Files.write(level, confirmed);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, confirmed, settings));

        Files.write(level, unconfirmed);
        authority.failCommit(Status.Code.DEADLINE_EXCEEDED, false);
        assertFalse(LoomWorldData.publishLevelData(level, unconfirmed, settings));
        assertEquals(2, authority.commitAttempts.size());
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());
        assertArrayEquals(unconfirmed, Files.readAllBytes(level));

        // A process restart clears in-memory pending state and lease keepers; marker/local on disk
        // are intentionally left as the failed save left them.
        LoomWorldData.resetForTests();
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertArrayEquals(confirmed, Files.readAllBytes(level));
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());
        assertArrayEquals(confirmed, authority.record(NAME).payload);
        Path quarantine = null;
        try (var files = Files.list(temporary)) {
            quarantine = files.filter(path -> path.getFileName().toString().startsWith("level.dat.loom-quarantine-"))
                    .findFirst().orElse(null);
        }
        assertNotNull(quarantine);
        assertArrayEquals(unconfirmed, Files.readAllBytes(quarantine));
    }

    @Test
    void restoreFailsClosedWhenQuarantineCannotPreserveDivergentLocal() throws Exception {
        Path level = levelFile();
        byte[] confirmed = "level-confirmed".getBytes(StandardCharsets.UTF_8);
        byte[] unpublished = "level-unpublished".getBytes(StandardCharsets.UTF_8);
        Files.write(level, confirmed);
        LoomWorldData.Settings settings = settings(false);
        assertTrue(LoomWorldData.publishLevelData(level, confirmed, settings));
        Files.write(level, unpublished);
        LoomWorldData.DataVersion before = LoomWorldData.inspectMarker(
                LoomWorldData.markerPath(level), settings).version();

        Files.setPosixFilePermissions(temporary, PosixFilePermissions.fromString("r-x------"));
        try {
            assertThrows(IllegalStateException.class,
                    () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)),
                    "an unsuccessful quarantine must not be followed by overwriting the only local copy");
            assertArrayEquals(unpublished, Files.readAllBytes(level));
            assertEquals(before, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());
            assertArrayEquals(confirmed, authority.record(NAME).payload);
        } finally {
            Files.setPosixFilePermissions(temporary, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    void restoreFallbackCoversUnavailableAndMissingRemoteOnlyWhenEnabled() throws Exception {
        Path level = levelFile();
        byte[] payload = "fallback-level".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, payload, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        LoomWorldData.Settings settings = settings(true);

        authority.clearRemote();
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(level));

        authority.putRemote(NAME, "remote-v2".getBytes(StandardCharsets.UTF_8), "node-b");
        authority.failHead(Status.Code.UNAVAILABLE);
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertEquals(1L, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().version());

        authority.clearHeadFailure();
        authority.clearRemote();
        Path fresh = temporary.resolve("fresh/level.dat");
        Files.createDirectories(fresh.getParent());
        assertDoesNotThrow(() -> LoomWorldData.restoreBeforeWorldLoad(fresh, config(false)));
        assertFalse(Files.exists(fresh));
    }

    @Test
    void restoreRejectsInvalidMarkerAndCorruptRemoteEvenWithFallback() throws Exception {
        Path level = levelFile();
        byte[] payload = "valid-level".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        Files.writeString(LoomWorldData.markerPath(level), "not-a-valid-marker");
        authority.putRemote(NAME, payload, "node-b");
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(level));

        Path clean = temporary.resolve("clean/level.dat");
        Files.createDirectories(clean.getParent());
        LoomWorldData.restoreBeforeWorldLoad(clean, config(false));
        authority.putRemote(NAME, "remote-v2".getBytes(StandardCharsets.UTF_8), "node-b");
        authority.corruptReadReceipt(true);
        assertThrows(RuntimeException.class, () -> LoomWorldData.restoreBeforeWorldLoad(clean, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(clean));
    }

    @Test
    void restoreMissingLocalWithValidMarkerAndInterruptedMarkerRecovery() throws Exception {
        Path level = levelFile();
        byte[] v1 = "level-v1".getBytes(StandardCharsets.UTF_8);
        byte[] v2 = "level-v2".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, v1, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        LoomWorldData.Settings settings = settings(false);

        Files.write(level, v2);
        authority.putRemote(NAME, v2, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        LoomWorldData.MarkerCheck recovered = LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings);
        assertEquals(2L, recovered.version().version());
        assertEquals(LoomWorldData.sha256Hex(v2), recovered.version().checksum());
        assertArrayEquals(v2, Files.readAllBytes(level));

        Files.delete(level);
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertFalse(Files.exists(level));
    }

    @Test
    void afterSaveAllSkipsPublishWhenSaveFailedAndPreservesDisabledBehavior() throws Exception {
        Path level = levelFile();
        byte[] payload = "level-save-failed".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        ShreddedPaperConfiguration.Loom config = config(false);

        assertFalse(LoomWorldData.afterSaveAll(level, config, true, false));
        assertFalse(LoomWorldData.afterSaveAll(level, config, false, false));
        assertFalse(LoomWorldData.afterSaveAll((net.minecraft.server.MinecraftServer) null, config, true, false));
        assertEquals(0, authority.commitAttempts.size());
        assertEquals(0, authority.acquireCalls());
        assertEquals(0, authority.appliedCommits.get());
        assertFalse(Files.exists(LoomWorldData.markerPath(level)));
        assertEquals(LoomWorldData.MarkerState.ABSENT,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings(false)).state());

        ShreddedPaperConfiguration.Loom disabled = new ShreddedPaperConfiguration().new Loom();
        assertTrue(LoomWorldData.afterSaveAll((net.minecraft.server.MinecraftServer) null, disabled, true, false));
        assertTrue(LoomWorldData.afterSaveAll((net.minecraft.server.MinecraftServer) null, disabled, false, true));

        assertTrue(LoomWorldData.afterSaveAll(level, config, true, true));
        assertEquals(1, authority.appliedCommits.get());
        assertArrayEquals(payload, authority.record(NAME).payload);
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings(false)).state());
    }

    @Test
    void startupRestoreAndPublishReuseFreshAnchorLease() throws Exception {
        Path level = levelFile();
        byte[] remote = "remote-seed".getBytes(StandardCharsets.UTF_8);
        authority.putRemote(NAME, remote, "node-b");
        LoomWorldData.restoreBeforeWorldLoad(level, config(false));
        assertArrayEquals(remote, Files.readAllBytes(level));
        assertTrue(authority.acquireCalls() > 0L);
        long renewalsAfterRestore = authority.renewCalls();
        long acquiresAfterRestore = authority.acquireCalls();
        assertTrue(renewalsAfterRestore > 0L);

        byte[] local = "local-after-restore".getBytes(StandardCharsets.UTF_8);
        Files.write(level, local);
        assertTrue(LoomWorldData.publishLevelData(level, local, settings(false)));
        assertEquals(renewalsAfterRestore, authority.renewCalls(),
                "a publish immediately after restore must reuse the fresh authority-granted lease");
        assertEquals(acquiresAfterRestore, authority.acquireCalls(),
                "a publish immediately after restore must not re-acquire the anchor lease");
        assertEquals(2L, authority.record(NAME).receipt.getVersion());
    }

    @Test
    void restoreAndPublishFailClosedWhenAnchorLeaseIsNotOwned() throws Exception {
        Path level = levelFile();
        byte[] payload = "preserved-local".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        authority.setAcquireOwnerOverride("node-b");
        assertThrows(IllegalStateException.class,
                () -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertFalse(Files.exists(LoomWorldData.markerPath(level)));

        assertFalse(LoomWorldData.publishLevelData(level, payload, settings(false)));
        assertEquals(0, authority.commitAttempts.size());
        assertFalse(Files.exists(LoomWorldData.markerPath(level)));
    }

    @Test
    void asyncQueueCoalescesSameKeyToLatestPayloadAndReusesCompletion() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            Path level = levelFile();
            byte[] firstPayload = "queued-v1".getBytes(StandardCharsets.UTF_8);
            byte[] secondPayload = "queued-v2".getBytes(StandardCharsets.UTF_8);
            Files.write(level, secondPayload);
            LoomWorldData.Settings settings = settings(false);
            CompletableFuture<Boolean> first = LoomWorldData.submitAsyncPublishForTests(level, firstPayload,
                    settings);
            CompletableFuture<Boolean> second = LoomWorldData.submitAsyncPublishForTests(level, secondPayload,
                    settings);
            assertSame(first, second);
            assertEquals(1L, LoomWorldData.coalescedPublishesForTests());
            assertEquals(1, LoomWorldData.maxQueuedPublishesForTests());
            gate.countDown();
            assertTrue(second.get(10L, TimeUnit.SECONDS));
            assertTrue(first.get(1L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertEquals(1, authority.commitAttempts.size());
            assertArrayEquals(secondPayload, authority.commitAttempts.get(0).getPayload().toByteArray());
            assertEquals(1, authority.appliedCommits.get());
            assertEquals(1L, authority.record(NAME).receipt.getVersion());
            assertEquals(LoomWorldData.sha256Hex(secondPayload),
                    LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version().checksum());
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void asyncQueueRejectsWhenPendingPublishBoundReached() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            ShreddedPaperConfiguration.Loom config = config(false);
            config.worldDataMaxPendingPublishes = 1;
            LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
            Path firstPath = temporary.resolve("first/level.dat");
            Path secondPath = temporary.resolve("second/level.dat");
            byte[] firstPayload = "first".getBytes(StandardCharsets.UTF_8);
            byte[] secondPayload = "second".getBytes(StandardCharsets.UTF_8);
            CompletableFuture<Boolean> first = LoomWorldData.submitAsyncPublishForTests(firstPath, firstPayload,
                    settings);
            assertFalse(LoomWorldData.submitAsyncPublish(secondPath, secondPayload, settings));
            assertEquals(1L, LoomWorldData.rejectedPublishesForTests());
            assertEquals(1, LoomWorldData.maxQueuedPublishesForTests());
            gate.countDown();
            assertTrue(first.get(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertEquals(1, authority.commitAttempts.size());
            assertArrayEquals(firstPayload, authority.record(NAME).payload);
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void asyncQueueRejectsWhenPendingByteBudgetWouldBeExceeded() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            ShreddedPaperConfiguration.Loom config = config(false);
            config.worldDataMaxPendingPublishes = 16;
            config.worldDataMaxPendingBytes = 8;
            LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
            byte[] payload = "123456".getBytes(StandardCharsets.UTF_8);
            Path firstPath = temporary.resolve("bytes-a/level.dat");
            Path secondPath = temporary.resolve("bytes-b/level.dat");
            CompletableFuture<Boolean> first = LoomWorldData.submitAsyncPublishForTests(firstPath, payload,
                    settings);
            assertFalse(LoomWorldData.submitAsyncPublish(secondPath, payload, settings));
            assertEquals(1L, LoomWorldData.rejectedPublishesForTests());
            CompletableFuture<Boolean> rejectedReplacement = LoomWorldData.submitAsyncPublishForTests(firstPath,
                    "1234567890".getBytes(StandardCharsets.UTF_8), settings);
            assertFalse(rejectedReplacement.get(1L, TimeUnit.SECONDS));
            assertEquals(2L, LoomWorldData.rejectedPublishesForTests());
            gate.countDown();
            assertTrue(first.get(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertEquals(1, authority.commitAttempts.size());
            assertArrayEquals(payload, authority.record(NAME).payload);
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    @Test
    void flushWaitsForLatestCoalescedPublishAndBlocksUntilComplete() throws Exception {
        Path level = levelFile();
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        try {
            byte[] oldPayload = "flush-old".getBytes(StandardCharsets.UTF_8);
            byte[] newPayload = "flush-new".getBytes(StandardCharsets.UTF_8);
            Files.write(level, newPayload);
            LoomWorldData.Settings settings = settings(false);
            CompletableFuture<Boolean> async = LoomWorldData.submitAsyncPublishForTests(level, oldPayload,
                    settings);
            CompletableFuture<Boolean> flush = LoomWorldData.submitFlushPublish(level, newPayload, settings);
            assertSame(async, flush);
            assertEquals(1L, LoomWorldData.coalescedPublishesForTests());
            gate.countDown();
            assertTrue(flush.get(10L, TimeUnit.SECONDS));
            assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
            assertEquals(1, authority.commitAttempts.size());
            assertArrayEquals(newPayload, authority.commitAttempts.get(0).getPayload().toByteArray());
            assertEquals(1, authority.appliedCommits.get());
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }

        byte[] payload = "flush-blocking".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        ShreddedPaperConfiguration.Loom config = config(false);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        authority.blockNextCommit(entered, release);
        ExecutorService callers = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> result = callers.submit(
                    () -> LoomWorldData.afterSaveAll(level, config, true, true));
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            assertFalse(result.isDone());
            release.countDown();
            assertTrue(result.get(10L, TimeUnit.SECONDS));
            assertEquals(2, authority.commitAttempts.size());
            assertEquals(2, authority.appliedCommits.get());
            assertTrue(Files.exists(LoomWorldData.markerPath(level)));
        } finally {
            release.countDown();
            callers.shutdownNow();
        }
    }

    @Test
    void asyncQueueCompletesFalseOnPublishFailureAndWorkerKeepsRunning() throws Exception {
        Path level = levelFile();
        byte[] first = "worker-fail".getBytes(StandardCharsets.UTF_8);
        Files.write(level, first);
        LoomWorldData.Settings settings = settings(false);
        authority.failCommit(Status.Code.FAILED_PRECONDITION, false);
        CompletableFuture<Boolean> failed = LoomWorldData.submitAsyncPublishForTests(level, first, settings);
        assertFalse(failed.get(10L, TimeUnit.SECONDS));
        assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
        assertEquals(1, authority.commitAttempts.size());
        assertEquals(0, authority.appliedCommits.get());
        assertEquals(LoomWorldData.MarkerState.ABSENT,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());

        authority.clearCommitFailure();
        byte[] second = "worker-ok".getBytes(StandardCharsets.UTF_8);
        Files.write(level, second);
        CompletableFuture<Boolean> ok = LoomWorldData.submitAsyncPublishForTests(level, second, settings);
        assertTrue(ok.get(10L, TimeUnit.SECONDS));
        assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
        assertEquals(2, authority.commitAttempts.size());
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(1L, authority.record(NAME).receipt.getVersion());
    }

    @Test
    void asyncQueuePreservesUnconfirmedPendingAcrossPublishes() throws Exception {
        Path level = levelFile();
        byte[] payload = "async-unconfirmed".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        LoomWorldData.Settings settings = settings(false);
        authority.failCommit(Status.Code.UNAVAILABLE, false);
        CompletableFuture<Boolean> first = LoomWorldData.submitAsyncPublishForTests(level, payload, settings);
        assertFalse(first.get(10L, TimeUnit.SECONDS));
        assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
        assertEquals(1, authority.commitAttempts.size());
        UUID operation = uuid(authority.commitAttempts.get(0).getOperationId());
        assertEquals(LoomWorldData.MarkerState.ABSENT,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());

        authority.clearCommitFailure();
        CompletableFuture<Boolean> second = LoomWorldData.submitAsyncPublishForTests(level, payload, settings);
        assertTrue(second.get(10L, TimeUnit.SECONDS));
        assertTrue(LoomWorldData.awaitPublishQueueIdleForTests(5000L));
        assertEquals(2, authority.commitAttempts.size());
        assertEquals(operation, uuid(authority.commitAttempts.get(1).getOperationId()));
        assertEquals(1, authority.appliedCommits.get());
        assertEquals(LoomWorldData.MarkerState.VALID,
                LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).state());
    }

    @Test
    void leaseKeeperRenewsTtlAndRenewsBeforeExpiry() throws Exception {
        Instant t0 = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(t0);
        authority.setClock(clock);
        authority.seedLease("node-a", 7L, t0.plusSeconds(1L));
        ShreddedPaperConfiguration.Loom config = config(false);
        config.leaseDurationMillis = 10_000;
        config.renewalIntervalMillis = 2_000;
        config.renewalMarginMillis = 2_000;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, clock, false);
        try {
            Lease lease = keeper.ensureFresh();
            assertEquals(7L, lease.epoch());
            assertEquals("node-a", lease.owner());
            assertEquals(Lease.State.LEADER, lease.state());
            assertEquals(t0.plusSeconds(10L), lease.expiresAt());
            assertEquals(1L, authority.renewCalls());
            assertNotNull(keeper.current());

            clock.advance(Duration.ofSeconds(6L));
            keeper.renewDue();
            assertEquals(1L, authority.renewCalls());
            assertEquals(t0.plusSeconds(10L), keeper.current().expiresAt());

            clock.advance(Duration.ofSeconds(2L));
            keeper.renewDue();
            assertEquals(2L, authority.renewCalls());
            assertEquals(t0.plusSeconds(18L), keeper.current().expiresAt());
            assertEquals(0L, keeper.lostCountForTests());
        } finally {
            keeper.close();
        }
    }

    @Test
    void leaseKeeperBackgroundHeartbeatRenewsWithoutOperations() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(false);
        config.leaseDurationMillis = 1_000;
        config.renewalIntervalMillis = 200;
        config.renewalMarginMillis = 300;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, Clock.systemUTC(), true);
        try {
            Lease lease = keeper.ensureFresh();
            assertEquals(7L, lease.epoch());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6L);
            while (authority.renewCalls() < 3L && System.nanoTime() < deadline) {
                Thread.sleep(25L);
            }
            assertTrue(authority.renewCalls() >= 3L, "background heartbeat did not renew the anchor lease");
            assertNotNull(keeper.current());
            assertEquals(0L, keeper.lostCountForTests());
        } finally {
            keeper.close();
        }
        long afterClose = authority.renewCalls();
        Thread.sleep(400L);
        assertEquals(afterClose, authority.renewCalls(), "closed keeper kept renewing");
    }

    @Test
    void leaseKeeperFailsClosedWhenLeaseIsNotWritableOrChangesEpoch() throws Exception {
        ShreddedPaperConfiguration.Loom config = config(false);
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);

        authority.setAcquireOwnerOverride("node-b");
        LoomWorldDataLeaseKeeper nonOwnerKeeper = new LoomWorldDataLeaseKeeper(settings, Clock.systemUTC(), false);
        try {
            assertThrows(IllegalStateException.class, nonOwnerKeeper::ensureFresh);
            assertNull(nonOwnerKeeper.current());
            assertTrue(nonOwnerKeeper.lostCountForTests() > 0L);
        } finally {
            nonOwnerKeeper.close();
        }

        authority.setAcquireOwnerOverride(null);
        authority.setAcquireExpired(true);
        LoomWorldDataLeaseKeeper expiredKeeper = new LoomWorldDataLeaseKeeper(settings, Clock.systemUTC(), false);
        try {
            assertThrows(IllegalStateException.class, expiredKeeper::ensureFresh);
            assertNull(expiredKeeper.current());
            assertTrue(expiredKeeper.lostCountForTests() > 0L);
        } finally {
            expiredKeeper.close();
        }

        authority.setAcquireExpired(false);
        authority.setRenewChangesEpoch(true);
        LoomWorldDataLeaseKeeper epochKeeper = new LoomWorldDataLeaseKeeper(settings, Clock.systemUTC(), false);
        try {
            assertThrows(IllegalStateException.class, epochKeeper::ensureFresh);
            assertNull(epochKeeper.current());
            assertTrue(epochKeeper.lostCountForTests() > 0L);
        } finally {
            epochKeeper.close();
        }
    }

    @Test
    void leaseKeeperFailsClosedOnRenewalFailureAndLogsLost() throws Exception {
        Instant t0 = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(t0);
        authority.setClock(clock);
        ShreddedPaperConfiguration.Loom config = config(false);
        config.leaseDurationMillis = 10_000;
        config.renewalIntervalMillis = 2_000;
        config.renewalMarginMillis = 2_000;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, clock, false);
        try {
            assertNotNull(keeper.ensureFresh());
            authority.failRenew(Status.Code.FAILED_PRECONDITION);
            clock.advance(Duration.ofSeconds(8L));
            keeper.renewDue();
            assertNull(keeper.current());
            assertEquals(1L, keeper.lostCountForTests());

            authority.setClock(Clock.systemUTC());
            authority.clearRenewFailure();
            authority.setRenewChangesEpoch(true);
            Path level = levelFile();
            byte[] payload = "fenced-after-lost".getBytes(StandardCharsets.UTF_8);
            Files.write(level, payload);
            assertFalse(LoomWorldData.publishLevelData(level, payload, settings));
            assertEquals(0, authority.commitAttempts.size());
            assertFalse(Files.exists(LoomWorldData.markerPath(level)));
        } finally {
            keeper.close();
        }
    }

    @Test
    void leaseKeeperRetriesTransientRenewalWhileLeaseStillValid() throws Exception {
        Instant t0 = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(t0);
        authority.setClock(clock);
        ShreddedPaperConfiguration.Loom config = config(false);
        config.leaseDurationMillis = 10_000;
        config.renewalIntervalMillis = 2_000;
        config.renewalMarginMillis = 2_000;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, clock, false);
        try {
            assertNotNull(keeper.ensureFresh());
            authority.failRenew(Status.Code.UNAVAILABLE);
            clock.advance(Duration.ofSeconds(8L));
            keeper.renewDue();
            assertNotNull(keeper.current());
            assertEquals(0L, keeper.lostCountForTests());

            clock.advance(Duration.ofSeconds(3L));
            keeper.renewDue();
            assertNull(keeper.current());
            assertEquals(1L, keeper.lostCountForTests());
        } finally {
            keeper.close();
        }
    }

    @Test
    void leaseKeeperForcesPlacementAuthorizedHandoffOfUnexpiredPreviousLease() throws Exception {
        Instant t0 = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(t0);
        authority.setClock(clock);
        authority.seedLease("node-old", 7L, t0.plusSeconds(120L));
        ShreddedPaperConfiguration.Loom config = config(false);
        config.leaseDurationMillis = 10_000;
        config.renewalIntervalMillis = 2_000;
        config.renewalMarginMillis = 2_000;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, clock, false);
        try {
            Lease lease = keeper.ensureFresh();
            assertEquals("node-a", lease.owner());
            assertEquals(Lease.State.LEADER, lease.state());
            assertEquals(8L, lease.epoch());
            assertEquals(t0.plusSeconds(10L), lease.expiresAt());
            assertEquals(1L, authority.forceHandoffCalls());
            assertEquals(0L, keeper.lostCountForTests());
        } finally {
            keeper.close();
        }
    }

    @Test
    void leaseKeeperFailsClosedWhenUnexpiredPreviousLeaseCannotBeHandedOff() throws Exception {
        Instant t0 = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(t0);
        authority.setClock(clock);
        authority.seedLease("node-old", 7L, t0.plusSeconds(120L));
        authority.failForceHandoff(Status.Code.FAILED_PRECONDITION);
        ShreddedPaperConfiguration.Loom config = config(false);
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        LoomWorldDataLeaseKeeper keeper = new LoomWorldDataLeaseKeeper(settings, clock, false);
        try {
            assertThrows(RuntimeException.class, keeper::ensureFresh);
            assertNull(keeper.current());
            assertEquals(1L, authority.forceHandoffCalls());
            assertTrue(keeper.lostCountForTests() > 0L);
        } finally {
            keeper.close();
        }
    }

    @Test
    void configurationValidatesLeaseRenewalAndQueueBounds() {
        ShreddedPaperConfiguration.Loom config = config(false);
        config.renewalIntervalMillis = 1500;
        config.renewalMarginMillis = 2500;
        config.worldDataMaxPendingPublishes = 3;
        config.worldDataMaxPendingBytes = 1024;
        LoomWorldData.Settings settings = LoomWorldData.Settings.from(config);
        assertEquals(Duration.ofMillis(1500), settings.renewalInterval());
        assertEquals(Duration.ofMillis(2500), settings.renewalMargin());
        assertEquals(3, settings.maxPendingPublishes());
        assertEquals(1024, settings.maxPendingBytes());

        ShreddedPaperConfiguration.Loom marginTooLarge = config(false);
        marginTooLarge.renewalMarginMillis = marginTooLarge.leaseDurationMillis + 1;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(marginTooLarge));

        ShreddedPaperConfiguration.Loom zeroMargin = config(false);
        zeroMargin.renewalMarginMillis = 0;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(zeroMargin));

        ShreddedPaperConfiguration.Loom intervalTooLarge = config(false);
        intervalTooLarge.renewalIntervalMillis = intervalTooLarge.renewalMarginMillis + 1;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(intervalTooLarge));

        ShreddedPaperConfiguration.Loom zeroQueue = config(false);
        zeroQueue.worldDataMaxPendingPublishes = 0;
        assertThrows(IllegalArgumentException.class, () -> LoomWorldData.Settings.from(zeroQueue));
    }

    @Test
    void shutdownDropsQueuedAsyncPublishesAndIsIdempotent() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        LoomWorldData.setPublishDrainGateForTests(gate);
        Path level = levelFile();
        byte[] payload = "dropped-on-shutdown".getBytes(StandardCharsets.UTF_8);
        Files.write(level, payload);
        LoomWorldData.Settings settings = settings(false);
        try {
            CompletableFuture<Boolean> queued = LoomWorldData.submitAsyncPublishForTests(level, payload,
                    settings);
            LoomWorldData.shutdown();
            LoomWorldData.shutdown();
            assertTrue(queued.isDone());
            assertFalse(queued.get(1L, TimeUnit.SECONDS));
            assertFalse(LoomWorldData.submitAsyncPublish(level, payload, settings));
            assertEquals(0, authority.appliedCommits.get());
        } finally {
            gate.countDown();
            LoomWorldData.setPublishDrainGateForTests(null);
        }
    }

    private static final class MutableClock extends Clock {
        private volatile Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration duration) {
            this.current = this.current.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return this.current;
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

    private static final class FakeAuthority implements AutoCloseable {
        private static final long EPOCH = 7L;
        private final String nodeId = "node-a";
        private final Server server;
        private final Map<String, Record> records = new LinkedHashMap<>();
        private final List<CommitWorldDataRequest> commitAttempts = new CopyOnWriteArrayList<>();
        private final AtomicLong worldVersion = new AtomicLong();
        private final AtomicInteger appliedCommits = new AtomicInteger();
        private final AtomicLong acquireCalls = new AtomicLong();
        private final AtomicLong renewCalls = new AtomicLong();
        private final Object leaseLock = new Object();
        private volatile Status.Code headFailure;
        private volatile Status.Code dataFailure;
        private volatile Status.Code commitFailure;
        private volatile boolean commitFailureAfterApply;
        private volatile boolean corruptReadReceipt;
        private volatile Clock clock = Clock.systemUTC();
        private volatile String acquireOwnerOverride;
        private volatile boolean acquireExpired;
        private volatile boolean renewChangesEpoch;
        private volatile Status.Code renewFailure;
        private final AtomicLong forceHandoffCalls = new AtomicLong();
        private volatile Status.Code forceHandoffFailure;
        private volatile CountDownLatch commitEntered;
        private volatile CountDownLatch commitRelease;
        private LeaseState activeLease;

        FakeAuthority() throws IOException {
            ServerBuilder<?> builder = ServerBuilder.forPort(0);
            builder.addService(new RegionService());
            builder.addService(new WorldService());
            this.server = builder.build().start();
        }

        String address() {
            return "127.0.0.1:" + this.server.getPort();
        }

        Record record(String name) {
            return this.records.get(name);
        }

        void putRemote(String name, byte[] payload, String writer) {
            Record previous = this.records.get(name);
            long previousSequence = previous == null ? 0L : previous.receipt.getSequence();
            long version = this.worldVersion.incrementAndGet();
            WorldDataReceipt receipt = receipt(name, payload, writer, previousSequence + 1L, version, EPOCH,
                    ByteString.copyFrom(uuidBytes()));
            this.records.put(name, new Record(receipt, payload.clone(), previousSequence));
        }

        void replaceRemoteSameVersion(String name, byte[] payload) {
            Record previous = this.records.get(name);
            WorldDataReceipt receipt = previous.receipt.toBuilder().setChecksum(checksum(payload)).build();
            this.records.put(name, new Record(receipt, payload.clone(), previous.previousSequence));
        }

        void clearRemote() {
            this.records.clear();
            this.worldVersion.set(0L);
        }

        void failHead(Status.Code code) {
            this.headFailure = code;
        }

        void clearHeadFailure() {
            this.headFailure = null;
        }

        void failCommit(Status.Code code, boolean afterApply) {
            this.commitFailure = code;
            this.commitFailureAfterApply = afterApply;
        }

        void clearCommitFailure() {
            this.commitFailure = null;
            this.commitFailureAfterApply = false;
        }

        void corruptReadReceipt(boolean corrupt) {
            this.corruptReadReceipt = corrupt;
        }

        long acquireCalls() {
            return this.acquireCalls.get();
        }

        long renewCalls() {
            return this.renewCalls.get();
        }

        long forceHandoffCalls() {
            return this.forceHandoffCalls.get();
        }

        void setClock(Clock clock) {
            this.clock = clock;
        }

        void seedLease(String owner, long epoch, Instant expiresAt) {
            synchronized (this.leaseLock) {
                this.activeLease = new LeaseState(epoch, owner, "leader", expiresAt, 1L);
            }
        }

        void setAcquireOwnerOverride(String owner) {
            this.acquireOwnerOverride = owner;
        }

        void setAcquireExpired(boolean expired) {
            this.acquireExpired = expired;
        }

        void setRenewChangesEpoch(boolean changesEpoch) {
            this.renewChangesEpoch = changesEpoch;
        }

        void failRenew(Status.Code code) {
            this.renewFailure = code;
        }

        void clearRenewFailure() {
            this.renewFailure = null;
        }

        void failForceHandoff(Status.Code code) {
            this.forceHandoffFailure = code;
        }

        void blockNextCommit(CountDownLatch entered, CountDownLatch release) {
            this.commitEntered = entered;
            this.commitRelease = release;
        }

        @Override
        public void close() throws Exception {
            this.server.shutdownNow();
            this.server.awaitTermination(5L, TimeUnit.SECONDS);
        }

        private WorldDataReceipt receipt(String name, byte[] payload, String writer, long sequence, long version,
                                         long epoch, ByteString operationId) {
            return WorldDataReceipt.newBuilder().setWorld(WORLD).setName(name).setSequence(sequence)
                    .setVersion(version).setWrittenEpoch(epoch).setOperationId(operationId)
                    .setWriterNodeId(writer).setChecksum(checksum(payload)).build();
        }

        private final class RegionService extends RegionServiceGrpc.RegionServiceImplBase {
            @Override
            public void acquire(AcquireRequest request, StreamObserver<LeaseResponse> observer) {
                if (!nodeId.equals(request.getNodeId())) {
                    observer.onError(Status.PERMISSION_DENIED.withDescription("node mismatch").asRuntimeException());
                    return;
                }
                final Instant now = clock.instant();
                final LeaseState lease;
                synchronized (leaseLock) {
                    acquireCalls.incrementAndGet();
                    if (acquireOwnerOverride != null) {
                        lease = new LeaseState(EPOCH, acquireOwnerOverride, "leader", now.plusSeconds(120L), 1L);
                        activeLease = lease;
                    } else if (acquireExpired) {
                        lease = new LeaseState(EPOCH, nodeId, "leader", now.minusSeconds(1L), 1L);
                        activeLease = lease;
                    } else if (activeLease != null && activeLease.expiresAt().isAfter(now)) {
                        if (!activeLease.owner().equals(nodeId)) {
                            observer.onError(Status.FAILED_PRECONDITION
                                    .withDescription("anchor lease is held by another owner")
                                    .asRuntimeException());
                            return;
                        }
                        // Loom Acquire returns the current grant for the same owner without extending TTL.
                        lease = activeLease;
                    } else {
                        long sequence = activeLease == null ? 1L : activeLease.sequence() + 1L;
                        lease = new LeaseState(EPOCH, nodeId, "leader",
                                now.plusMillis(request.getLeaseDurationMs()), sequence);
                        activeLease = lease;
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
                if (renewFailure != null) {
                    observer.onError(Status.fromCode(renewFailure).withDescription("injected renew failure")
                            .asRuntimeException());
                    return;
                }
                final Instant now = clock.instant();
                final LeaseState lease;
                synchronized (leaseLock) {
                    renewCalls.incrementAndGet();
                    final LeaseState current = activeLease;
                    if (current == null || current.epoch() != request.getEpoch()
                            || !current.owner().equals(request.getNodeId())
                            || !current.expiresAt().isAfter(now)) {
                        observer.onError(Status.FAILED_PRECONDITION
                                .withDescription("anchor lease is not held or already expired").asRuntimeException());
                        return;
                    }
                    long epoch = renewChangesEpoch ? current.epoch() + 1L : current.epoch();
                    lease = new LeaseState(epoch, current.owner(), "leader",
                            now.plusMillis(request.getLeaseDurationMs()), current.sequence());
                    activeLease = lease;
                }
                observer.onNext(leaseResponse(lease));
                observer.onCompleted();
            }

            @Override
            public void forceHandoff(ForceHandoffRequest request, StreamObserver<LeaseResponse> observer) {
                if (!nodeId.equals(request.getNodeId())) {
                    observer.onError(Status.PERMISSION_DENIED.withDescription("node mismatch").asRuntimeException());
                    return;
                }
                final Instant now = clock.instant();
                final LeaseState lease;
                synchronized (leaseLock) {
                    forceHandoffCalls.incrementAndGet();
                    if (forceHandoffFailure != null) {
                        observer.onError(Status.fromCode(forceHandoffFailure)
                                .withDescription("injected force handoff failure").asRuntimeException());
                        return;
                    }
                    long epoch = activeLease == null ? EPOCH : activeLease.epoch() + 1L;
                    long sequence = activeLease == null ? 1L : activeLease.sequence() + 1L;
                    lease = new LeaseState(epoch, nodeId, "leader",
                            now.plusMillis(request.getLeaseDurationMs()), sequence);
                    activeLease = lease;
                }
                observer.onNext(leaseResponse(lease));
                observer.onCompleted();
            }
        }

        private static LeaseResponse leaseResponse(LeaseState lease) {
            return LeaseResponse.newBuilder().setEpoch(lease.epoch()).setOwner(lease.owner())
                    .setState(lease.state())
                    .setLeaseExpiresAt(Timestamp.newBuilder().setSeconds(lease.expiresAt().getEpochSecond())
                            .setNanos(lease.expiresAt().getNano()))
                    .setSequence(lease.sequence()).build();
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
                Record existing = records.get(request.getName());
                if (existing != null && existing.receipt.getOperationId().equals(request.getOperationId())) {
                    if (existing.previousSequence == request.getPreviousSequence()
                            && existing.receipt.getChecksum().equals(checksum(request.getPayload().toByteArray()))) {
                        observer.onNext(existing.receipt);
                        observer.onCompleted();
                    } else {
                        observer.onError(Status.ALREADY_EXISTS.withDescription("operation mismatch")
                                .asRuntimeException());
                    }
                    return;
                }
                long expected = existing == null ? 0L : existing.receipt.getSequence();
                if (request.getPreviousSequence() != expected) {
                    observer.onError(Status.ABORTED.withDescription("previous sequence mismatch")
                            .asRuntimeException());
                    return;
                }
                if (commitFailure != null && !commitFailureAfterApply) {
                    observer.onError(Status.fromCode(commitFailure).withDescription("injected before apply")
                            .asRuntimeException());
                    return;
                }
                CountDownLatch blockEntered = commitEntered;
                CountDownLatch blockRelease = commitRelease;
                if (blockEntered != null) {
                    commitEntered = null;
                    commitRelease = null;
                    blockEntered.countDown();
                    try {
                        if (!blockRelease.await(15L, TimeUnit.SECONDS)) {
                            observer.onError(Status.DEADLINE_EXCEEDED
                                    .withDescription("blocked commit timed out").asRuntimeException());
                            return;
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        observer.onError(Status.CANCELLED
                                .withDescription("blocked commit interrupted").asRuntimeException());
                        return;
                    }
                }
                long sequence = request.getPreviousSequence() + 1L;
                long version = worldVersion.incrementAndGet();
                WorldDataReceipt receipt = receipt(request.getName(), request.getPayload().toByteArray(),
                        request.getNodeId(), sequence, version, EPOCH, request.getOperationId());
                records.put(request.getName(), new Record(receipt, request.getPayload().toByteArray(),
                        request.getPreviousSequence()));
                appliedCommits.incrementAndGet();
                if (commitFailure != null) {
                    observer.onError(Status.fromCode(commitFailure).withDescription("injected after apply")
                            .asRuntimeException());
                    return;
                }
                observer.onNext(receipt);
                observer.onCompleted();
            }

            @Override
            public void readWorldData(ReadWorldDataRequest request, StreamObserver<StoredWorldData> observer) {
                if (dataFailure != null) {
                    observer.onError(Status.fromCode(dataFailure).withDescription("injected read failure")
                            .asRuntimeException());
                    return;
                }
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner")
                            .asRuntimeException());
                    return;
                }
                Record record = records.get(request.getName());
                if (record == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("missing world data").asRuntimeException());
                    return;
                }
                WorldDataReceipt receipt = record.receipt;
                if (corruptReadReceipt) {
                    receipt = receipt.toBuilder().setChecksum(ByteString.copyFrom(new byte[32])).build();
                }
                observer.onNext(StoredWorldData.newBuilder().setReceipt(receipt)
                        .setPayload(ByteString.copyFrom(record.payload)).build());
                observer.onCompleted();
            }

            @Override
            public void readWorldHead(ReadWorldHeadRequest request, StreamObserver<WorldHead> observer) {
                if (headFailure != null) {
                    observer.onError(Status.fromCode(headFailure).withDescription("injected head failure")
                            .asRuntimeException());
                    return;
                }
                if (!nodeId.equals(request.getNodeId()) || request.getEpoch() != EPOCH) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("not owner")
                            .asRuntimeException());
                    return;
                }
                List<Record> sorted = new ArrayList<>(records.values());
                sorted.sort(Comparator.comparing(record -> record.receipt.getName()));
                WorldHead.Builder head = WorldHead.newBuilder().setWorld(WORLD);
                Record latest = null;
                for (Record record : sorted) {
                    WorldDataReceipt receipt = record.receipt;
                    head.addEntries(WorldDataHeadEntry.newBuilder().setName(receipt.getName())
                            .setSequence(receipt.getSequence()).setVersion(receipt.getVersion())
                            .setWrittenEpoch(receipt.getWrittenEpoch()).setWriterNodeId(receipt.getWriterNodeId())
                            .setChecksum(receipt.getChecksum()).build());
                    if (latest == null || receipt.getVersion() > latest.receipt.getVersion()) {
                        latest = record;
                    }
                }
                if (latest != null) {
                    head.setVersion(latest.receipt.getVersion())
                            .setWrittenEpoch(latest.receipt.getWrittenEpoch())
                            .setWriterNodeId(latest.receipt.getWriterNodeId());
                }
                observer.onNext(head.build());
                observer.onCompleted();
            }
        }

        private record Record(WorldDataReceipt receipt, byte[] payload, long previousSequence) {
        }

        private record LeaseState(long epoch, String owner, String state, Instant expiresAt, long sequence) {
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

    @SuppressWarnings("unused")
    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }
}

@Suite
@SelectClasses({LoomWorldDataTest.class, LoomWorldDataSavedDataTest.class})
final class LoomWorldDataTestSuite {
}
