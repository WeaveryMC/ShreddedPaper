package io.multipaper.shreddedpaper.loom;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.v1.AcquireRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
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
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        config.leaseDurationMillis = 5000;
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
    void restoreLocalAheadCorruptAndSameVersionConflictFailClosed() throws Exception {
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
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(true)));
        assertArrayEquals(corrupt, Files.readAllBytes(level));
        assertEquals(markerV1, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());

        Files.write(level, payload);
        byte[] conflicting = "same-version-different-payload".getBytes(StandardCharsets.UTF_8);
        authority.replaceRemoteSameVersion(NAME, conflicting);
        assertThrows(IllegalStateException.class, () -> LoomWorldData.restoreBeforeWorldLoad(level, config(false)));
        assertArrayEquals(payload, Files.readAllBytes(level));
        assertEquals(markerV1, LoomWorldData.inspectMarker(LoomWorldData.markerPath(level), settings).version());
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
        private volatile Status.Code headFailure;
        private volatile Status.Code dataFailure;
        private volatile Status.Code commitFailure;
        private volatile boolean commitFailureAfterApply;
        private volatile boolean corruptReadReceipt;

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
                observer.onNext(LeaseResponse.newBuilder().setEpoch(EPOCH).setOwner(nodeId).setState("leader")
                        .setLeaseExpiresAt(Timestamp.newBuilder()
                                .setSeconds(Instant.now().plusSeconds(120L).getEpochSecond()))
                        .setSequence(1L).build());
                observer.onCompleted();
            }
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
@SelectClasses(LoomWorldDataTest.class)
final class LoomWorldDataTestSuite {
}
