package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.PlayerDataQueryView;
import mc.weavery.loom.region.PlayerDataRecordView;
import mc.weavery.loom.region.PlayerDataView;
import mc.weavery.loom.region.PlayerSessionClient;
import mc.weavery.loom.region.PlayerSessionView;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.players.PlayerList;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.PlayerDataStorage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(20)
final class LoomPlayerDataRestoreSafetyTest {
    private static final UUID PLAYER = UUID.fromString("123e4567-e89b-42d3-a456-426614174000");
    private static final String NODE_A = "node-a";
    private static final String NODE_B = "node-b";
    private static final String REGION_WORLD = "minecraft:overworld";
    private static final long SESSION_EPOCH = 7L;

    @TempDir
    Path root;
    private Path dataFile;
    private Path statsFile;
    private Path advancementsFile;

    @BeforeAll
    static void bootstrapMinecraft() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @BeforeEach
    void setUp() throws IOException {
        Path dataDir = root.resolve("players").resolve("data");
        Path statsDir = root.resolve("players").resolve("stats");
        Path advancementsDir = root.resolve("players").resolve("advancements");
        Files.createDirectories(dataDir);
        Files.createDirectories(statsDir);
        Files.createDirectories(advancementsDir);
        dataFile = dataDir.resolve(PLAYER + ".dat");
        statsFile = statsDir.resolve(PLAYER + ".json");
        advancementsFile = advancementsDir.resolve(PLAYER + ".json");
    }

    @Test
    void backupRetentionIsClampedToSafeRange() {
        assertEquals(1, LoomPlayerDataReplication.sanitizeBackupRetention(-5));
        assertEquals(1, LoomPlayerDataReplication.sanitizeBackupRetention(0));
        assertEquals(5, LoomPlayerDataReplication.sanitizeBackupRetention(5));
        assertEquals(LoomPlayerDataReplication.MAX_BACKUP_RETENTION,
                LoomPlayerDataReplication.sanitizeBackupRetention(1000));
    }

    @Test
    void markerValidationChecksChecksumAndStatsAdvancementsPresence() throws Exception {
        byte[] data = data("local-data");
        byte[] stats = data("{\"stats\":{}}");
        byte[] advancements = data("{\"adv\":{}}");
        writeLocal(data, stats, advancements);
        byte[] encoded = LoomPlayerSnapshot.of(PLAYER, data, stats, advancements).encode();
        String checksum = LoomPlayerDataReplication.sha256Hex(encoded);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 3L, checksum, NODE_A, true, true);

        LoomPlayerDataReplication.MarkerCheck valid = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, valid.state());
        assertEquals(3L, valid.applied().version());
        assertEquals(checksum, valid.applied().checksum());
        assertEquals(NODE_A, valid.applied().sourceNodeId());

        Files.delete(statsFile);
        assertInvalid("stats_missing");
        writeLocal(data, stats, advancements);
        Files.delete(advancementsFile);
        assertInvalid("advancements_missing");
        writeLocal(data, stats, advancements);
        Files.write(dataFile, data("tampered-data"));
        assertInvalid("checksum_mismatch");
        writeLocal(data, stats, advancements);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 3L, "0".repeat(64), NODE_A, true, true);
        assertInvalid("checksum_mismatch");
        Files.delete(dataFile);
        assertInvalid("player_data_missing");
    }

    @Test
    void markerValidationRejectsMalformedFieldsAndSupportsLegacyMarkers() throws Exception {
        byte[] data = data("legacy-data");
        byte[] stats = data("{\"stats\":{}}");
        byte[] advancements = data("{\"adv\":{}}");
        writeLocal(data, stats, advancements);
        String checksum = LoomPlayerDataReplication.sha256Hex(
                LoomPlayerSnapshot.of(PLAYER, data, stats, advancements).encode());
        Path marker = LoomPlayerDataReplication.markerPath(dataFile, PLAYER);
        Files.createDirectories(marker.getParent());
        // Legacy markers had no statsPresent/advancementsPresent fields; the checksum still validates them.
        Files.writeString(marker, "version=2\nchecksum=" + checksum + "\nsourceNodeId=" + NODE_A + "\n",
                StandardCharsets.UTF_8);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID,
                LoomPlayerDataReplication.inspectMarker(dataFile, statsFile, advancementsFile, PLAYER).state());

        Files.writeString(marker, "version=not-a-number\nchecksum=" + checksum + "\nsourceNodeId=" + NODE_A + "\n",
                StandardCharsets.UTF_8);
        assertInvalid("version_invalid");
        Files.writeString(marker, "version=2\nchecksum=short\nsourceNodeId=" + NODE_A + "\n",
                StandardCharsets.UTF_8);
        assertInvalid("fields_invalid");
        Files.delete(marker);
        assertEquals(LoomPlayerDataReplication.MarkerState.ABSENT,
                LoomPlayerDataReplication.inspectMarker(dataFile, statsFile, advancementsFile, PLAYER).state());
    }

    @Test
    void markerCoversRemoteOnlyForNewerOrIdenticalMetadata() {
        LoomPlayerDataReplication.MarkerCheck valid = new LoomPlayerDataReplication.MarkerCheck(
                LoomPlayerDataReplication.MarkerState.VALID,
                new LoomPlayerDataReplication.AppliedVersion(3L, "a".repeat(64), NODE_A), "ok");
        PlayerDataView same = view(3L, NODE_A, "a".repeat(64), data("s"));
        PlayerDataView older = view(2L, NODE_A, "a".repeat(64), data("o"));
        PlayerDataView checksumMismatch = view(3L, NODE_A, "b".repeat(64), data("m"));
        PlayerDataView sourceMismatch = view(3L, NODE_B, "a".repeat(64), data("n"));
        PlayerDataView newer = view(4L, NODE_A, "a".repeat(64), data("n"));
        LoomPlayerDataReplication.MarkerCheck invalid = new LoomPlayerDataReplication.MarkerCheck(
                LoomPlayerDataReplication.MarkerState.INVALID, null, "checksum_mismatch");

        assertTrue(LoomPlayerDataReplication.localMarkerCoversRemote(valid, same));
        assertTrue(LoomPlayerDataReplication.localMarkerCoversRemote(valid, older));
        assertFalse(LoomPlayerDataReplication.localMarkerCoversRemote(valid, checksumMismatch));
        assertFalse(LoomPlayerDataReplication.localMarkerCoversRemote(valid, sourceMismatch));
        assertFalse(LoomPlayerDataReplication.localMarkerCoversRemote(valid, newer));
        assertFalse(LoomPlayerDataReplication.localMarkerCoversRemote(invalid, older));
    }

    @Test
    void goodRemoteSnapshotRestoresFilesWritesMarkerAndBacksUpLocal() throws Exception {
        byte[] oldData = data("old-data");
        byte[] oldStats = data("old-stats");
        byte[] oldAdvancements = data("old-adv");
        writeLocal(oldData, oldStats, oldAdvancements);
        byte[] newData = data("new-data");
        byte[] newStats = data("new-stats");
        byte[] newAdvancements = data("new-adv");
        byte[] encoded = LoomPlayerSnapshot.of(PLAYER, newData, newStats, newAdvancements).encode();
        PlayerDataView remote = view(2L, NODE_A, LoomPlayerDataReplication.sha256Hex(encoded), encoded);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, mock(PlayerSessionClient.class), NODE_A, dataFile, statsFile, advancementsFile, remote,
                absentMarker(), SESSION_EPOCH, true, 5);

        assertTrue(outcome.filesRestored());
        assertNull(outcome.fallback());
        assertEquals(2L, outcome.appliedVersion());
        assertArrayEquals(newData, Files.readAllBytes(dataFile));
        assertArrayEquals(newStats, Files.readAllBytes(statsFile));
        assertArrayEquals(newAdvancements, Files.readAllBytes(advancementsFile));
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertEquals(2L, marker.applied().version());
        assertEquals(remote.snapshotChecksum(), marker.applied().checksum());
        assertEquals(NODE_A, marker.applied().sourceNodeId());
        assertBackupContains("old-data");
        assertFalse(Files.exists(LoomPlayerDataReplication.quarantineDirectory(dataFile)));
    }

    @Test
    void badRemoteSnapshotQuarantinesAndFallsBackToPreviousVersion() throws Exception {
        byte[] localData = data("local-data");
        byte[] localStats = data("local-stats");
        byte[] localAdvancements = data("local-adv");
        writeLocal(localData, localStats, localAdvancements);
        byte[] previousData = data("previous-data");
        byte[] previousStats = data("previous-stats");
        byte[] previousAdvancements = data("previous-adv");
        byte[] previousEncoded = LoomPlayerSnapshot.of(PLAYER, previousData, previousStats, previousAdvancements).encode();
        PlayerDataView previous = view(2L, NODE_B, LoomPlayerDataReplication.sha256Hex(previousEncoded), previousEncoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(previous);
        byte[] badBytes = data("not-a-snapshot");
        PlayerDataView remote = view(3L, NODE_A, "c".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertTrue(outcome.filesRestored());
        assertEquals("previous_version", outcome.fallback());
        assertEquals(2L, outcome.appliedVersion());
        assertEquals(NODE_B, outcome.sourceNodeId());
        assertArrayEquals(previousData, Files.readAllBytes(dataFile));
        assertArrayEquals(previousStats, Files.readAllBytes(statsFile));
        assertArrayEquals(previousAdvancements, Files.readAllBytes(advancementsFile));
        verify(client).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertEquals(2L, marker.applied().version());
        assertQuarantineContains(badBytes);
        assertBackupContains("local-data");
    }

    @Test
    void badRemoteSnapshotFallsBackToLocalWhenNoPreviousExists() throws Exception {
        byte[] localData = data("local-data");
        byte[] localStats = data("local-stats");
        writeLocal(localData, localStats, null);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "d".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        assertArrayEquals(localStats, Files.readAllBytes(statsFile));
        assertFalse(Files.exists(advancementsFile));
        assertQuarantineContains(badBytes);
    }

    @Test
    void badRemoteSnapshotFallsBackToFreshStartWhenNoLocalFilesExist() throws Exception {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "e".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("fresh_start", outcome.fallback());
        assertFalse(Files.exists(dataFile));
        assertQuarantineContains(badBytes);
        assertFalse(Files.exists(LoomPlayerDataReplication.backupDirectory(dataFile)));
    }

    @Test
    void badSnapshotFailsClosedWhenFallbackIsDisabledButStillQuarantines() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "f".repeat(64), badBytes);
        PlayerSessionClient client = mock(PlayerSessionClient.class);

        assertThrows(IOException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, false, 5));

        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        assertQuarantineContains(badBytes);
        assertFalse(Files.exists(LoomPlayerDataReplication.backupDirectory(dataFile)));
    }

    @Test
    void restoreFailureRollsBackLocalFilesThenFallsBackToLocal() throws Exception {
        byte[] localData = data("local-data");
        byte[] localStats = data("local-stats");
        writeLocal(localData, localStats, null);
        Files.createDirectories(advancementsFile);
        byte[] newData = data("new-data");
        byte[] newStats = data("new-stats");
        byte[] newAdvancements = data("new-adv");
        byte[] encoded = LoomPlayerSnapshot.of(PLAYER, newData, newStats, newAdvancements).encode();
        PlayerDataView remote = view(3L, NODE_A, LoomPlayerDataReplication.sha256Hex(encoded), encoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        assertArrayEquals(localStats, Files.readAllBytes(statsFile));
        assertFalse(Files.exists(advancementsFile));
        assertBackupContains("local-data");
        assertQuarantineContains(encoded);
    }

    @Test
    void badPreviousSnapshotRollsBackAndFallsBackToLocal() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        byte[] badCurrent = data("bad-current");
        byte[] badPrevious = data("bad-previous");
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenReturn(view(2L, NODE_B, "1".repeat(64), badPrevious));
        PlayerDataView remote = view(3L, NODE_A, "2".repeat(64), badCurrent);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        assertQuarantineContains(badCurrent);
    }

    @Test
    void backupRetentionPrunesOldDirectoriesAndRollbackRestoresAllFourFiles() throws Exception {
        byte[] data = data("original-data");
        byte[] oldData = data("original-old");
        byte[] stats = data("original-stats");
        byte[] advancements = data("original-adv");
        writeLocal(data, stats, advancements);
        Files.write(dataFile.resolveSibling(dataFile.getFileName() + "_old"), oldData);
        List<LoomPlayerDataReplication.LocalBackup> backups = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            backups.add(LoomPlayerDataReplication.backupLocalFiles(dataFile, statsFile, advancementsFile,
                    PLAYER, 2L, 3));
        }

        List<Path> directories = backupDirectories();
        assertEquals(3, directories.size());
        assertTrue(Files.exists(backups.get(4).directory()));
        assertTrue(Files.exists(backups.get(3).directory()));
        assertTrue(Files.exists(backups.get(2).directory()));
        assertFalse(Files.exists(backups.get(0).directory()));
        assertFalse(Files.exists(backups.get(1).directory()));

        LoomPlayerDataReplication.LocalBackup newest = backups.get(4);
        assertArrayEquals(oldData, Files.readAllBytes(newest.directory().resolve(dataFile.getFileName() + "_old")));
        Files.write(dataFile, data("changed-data"));
        Files.delete(statsFile);
        Files.write(advancementsFile, data("changed-adv"));
        LoomPlayerDataReplication.restoreLocalBackup(newest, dataFile, statsFile, advancementsFile);

        assertArrayEquals(data, Files.readAllBytes(dataFile));
        assertArrayEquals(oldData, Files.readAllBytes(dataFile.resolveSibling(dataFile.getFileName() + "_old")));
        assertArrayEquals(stats, Files.readAllBytes(statsFile));
        assertArrayEquals(advancements, Files.readAllBytes(advancementsFile));
    }

    @Test
    void rollbackDeletesFilesThatWereAbsentAtBackupTime() throws Exception {
        byte[] data = data("only-data");
        writeLocal(data, null, null);
        LoomPlayerDataReplication.LocalBackup backup = LoomPlayerDataReplication.backupLocalFiles(
                dataFile, statsFile, advancementsFile, PLAYER, 2L, 5);
        Files.write(statsFile, data("later-stats"));
        Files.write(advancementsFile, data("later-adv"));
        Files.write(dataFile, data("changed"));

        LoomPlayerDataReplication.restoreLocalBackup(backup, dataFile, statsFile, advancementsFile);

        assertArrayEquals(data, Files.readAllBytes(dataFile));
        assertFalse(Files.exists(statsFile));
        assertFalse(Files.exists(advancementsFile));
    }

    @Test
    void rollbackRejectsCorruptedBackupAndEmptyBackupCreatesNoDirectory() throws Exception {
        byte[] data = data("data");
        writeLocal(data, null, null);
        LoomPlayerDataReplication.LocalBackup backup = LoomPlayerDataReplication.backupLocalFiles(
                dataFile, statsFile, advancementsFile, PLAYER, 2L, 5);
        Path backedUpData = backup.directory().resolve(dataFile.getFileName());
        Files.write(backedUpData, data("corrupted-backup"));
        Files.write(dataFile, data("changed-current"));

        assertThrows(IOException.class, () -> LoomPlayerDataReplication.restoreLocalBackup(
                backup, dataFile, statsFile, advancementsFile));
        assertArrayEquals(data("changed-current"), Files.readAllBytes(dataFile));

        int backupsBeforeEmpty = backupDirectories().size();
        Files.delete(dataFile);
        LoomPlayerDataReplication.LocalBackup empty = LoomPlayerDataReplication.backupLocalFiles(
                dataFile, statsFile, advancementsFile, PLAYER, 2L, 5);
        assertNull(empty.directory());
        assertEquals(backupsBeforeEmpty, backupDirectories().size(),
                "an empty local state must not create another backup directory");
    }

    @Test
    void previousVersionFenceOrPermissionDeniedFailsClosed() throws Exception {
        byte[] localData = data("local-data");
        for (Status status : new Status[] {
                Status.FAILED_PRECONDITION.withDescription("not_owner"),
                Status.PERMISSION_DENIED.withDescription("not authorized")}) {
            writeLocal(localData, null, null);
            PlayerSessionClient client = mock(PlayerSessionClient.class);
            stubOwned(client);
            when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                    .thenThrow(new StatusRuntimeException(status));
            byte[] badBytes = data("bad-fence");
            PlayerDataView remote = view(3L, NODE_A, "a".repeat(64), badBytes);

            assertThrows(IOException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                    PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                    SESSION_EPOCH, true, 5));

            assertArrayEquals(localData, Files.readAllBytes(dataFile));
            verify(client).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
        }
    }

    @Test
    void staleOwnershipBlocksFallbackWithoutCallingPrevious() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_B, SESSION_EPOCH));
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "b".repeat(64), badBytes);

        assertThrows(IllegalStateException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5));

        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        verify(client, never()).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
    }

    @Test
    void invalidRemoteSnapshotRejectsStaleCurrentSessionBeforeFallback() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                recordView(5L, "a".repeat(64)), NODE_B, SESSION_EPOCH, PlayerSessionView.State.ACTIVE));

        assertThrows(IllegalStateException.class, () -> LoomPlayerDataReplication.handleInvalidRemoteSnapshot(
                client, NODE_A, PLAYER, SESSION_EPOCH, dataFile, statsFile, advancementsFile, true, 5,
                new IllegalStateException("player data snapshot checksum mismatch")));

        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        verify(client, never()).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
    }

    @Test
    void invalidRemoteSnapshotWithCurrentOwnershipCanFallbackToLocal() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                recordView(5L, "a".repeat(64)), NODE_A, SESSION_EPOCH, PlayerSessionView.State.ACTIVE));
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.handleInvalidRemoteSnapshot(
                client, NODE_A, PLAYER, SESSION_EPOCH, dataFile, statsFile, advancementsFile, true, 5,
                new IllegalStateException("player data snapshot checksum mismatch"));

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        verify(client).queryPlayerData(PLAYER);
    }

    @Test
    void onlyExplicitSnapshotCorruptionIsFallbackEligible() {
        assertTrue(LoomPlayerDataReplication.isExplicitSnapshotCorruption(
                new IllegalStateException("player data snapshot checksum mismatch")));
        assertTrue(LoomPlayerDataReplication.isExplicitSnapshotCorruption(
                new IllegalStateException("player data snapshot size does not match the record")));
        assertFalse(LoomPlayerDataReplication.isExplicitSnapshotCorruption(
                new IllegalStateException("player data record has an unsupported format or version")));
        assertFalse(LoomPlayerDataReplication.isExplicitSnapshotCorruption(
                new IllegalStateException("player data record has an invalid Region")));
        assertFalse(LoomPlayerDataReplication.isExplicitSnapshotCorruption(
                new IllegalArgumentException("player data snapshot checksum mismatch")));
        assertTrue(LoomPlayerDataReplication.isSnapshotFormatIncompatible(
                new IOException("unsupported player snapshot format version 9")));
        assertTrue(LoomPlayerDataReplication.isSnapshotFormatIncompatible(
                new IOException("player snapshot has unknown presence flags 0x80")));
        assertFalse(LoomPlayerDataReplication.isSnapshotFormatIncompatible(
                new IOException("player snapshot checksum mismatch")));
    }

    @Test
    void pendingLocalMarkerProtectsNewerLocalSaveFromOldRemote() throws Exception {
        byte[] newData = data("new-local-data");
        byte[] newStats = data("new-local-stats");
        writeLocal(newData, newStats, null);
        String localChecksum = snapshotChecksum(newData, newStats, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, localChecksum, NODE_A, true, false, true);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertTrue(marker.applied().pending());

        byte[] oldEncoded = LoomPlayerSnapshot.of(PLAYER, data("old-data"), data("old-stats"), null).encode();
        PlayerDataView remote = view(4L, NODE_A, LoomPlayerDataReplication.sha256Hex(oldEncoded), oldEncoded);
        assertEquals(LoomPlayerDataReplication.RestoreDecision.SKIP_PENDING_LOCAL_AHEAD,
                LoomPlayerDataReplication.decideRestore(marker, remote));
        assertArrayEquals(newData, Files.readAllBytes(dataFile));
        assertArrayEquals(newStats, Files.readAllBytes(statsFile));
    }

    @Test
    void pendingMarkerWithPublishedChecksumUpdatesMarkerAndPendingConflictFailsClosed() throws Exception {
        byte[] data = data("local-data");
        byte[] stats = data("local-stats");
        writeLocal(data, stats, null);
        String checksum = snapshotChecksum(data, stats, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 4L, checksum, NODE_A, true, false, true);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        PlayerDataView matching = view(5L, NODE_A, checksum, data("placeholder"));
        assertEquals(LoomPlayerDataReplication.RestoreDecision.UPDATE_MARKER_AND_SKIP,
                LoomPlayerDataReplication.decideRestore(marker, matching));

        PlayerDataView conflicting = view(5L, NODE_A, "f".repeat(64), data("different"));
        assertEquals(LoomPlayerDataReplication.RestoreDecision.LOCAL_PENDING_CONFLICT,
                LoomPlayerDataReplication.decideRestore(marker, conflicting));
    }

    @Test
    void invalidMarkerAtOrAheadOfRemoteVersionFailsClosedAsLocalAheadOrCorrupt() throws Exception {
        byte[] newData = data("new-local-data");
        writeLocal(newData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, "0".repeat(64), NODE_A, true, false, false);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.INVALID, marker.state());
        assertNotNull(marker.applied());
        PlayerDataView remote = view(5L, NODE_A, "1".repeat(64), data("remote"));
        assertEquals(LoomPlayerDataReplication.RestoreDecision.LOCAL_AHEAD_OR_CORRUPT,
                LoomPlayerDataReplication.decideRestore(marker, remote));
        assertArrayEquals(newData, Files.readAllBytes(dataFile));
    }

    @Test
    void validLocalMarkerIsPreferredOverPreviousFallback() throws Exception {
        byte[] localData = data("local-v5");
        writeLocal(localData, null, null);
        String localChecksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, localChecksum, NODE_A, false, false, false);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        byte[] previousEncoded = LoomPlayerSnapshot.of(PLAYER, data("previous-v4"), null, null).encode();
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(
                view(4L, NODE_B, LoomPlayerDataReplication.sha256Hex(previousEncoded), previousEncoded));
        PlayerDataView remote = view(5L, NODE_A, "2".repeat(64), data("bad-remote-v5"));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, marker,
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        verify(client, never()).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
    }

    @Test
    void validLocalOlderThanRemoteButNotOlderThanPreviousIsPreferred() throws Exception {
        byte[] localData = data("local-v4");
        writeLocal(localData, null, null);
        String localChecksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 4L, localChecksum, NODE_A, false, false, false);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        byte[] previousEncoded = LoomPlayerSnapshot.of(PLAYER, data("previous-v4-other"), null, null).encode();
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(
                view(4L, NODE_B, LoomPlayerDataReplication.sha256Hex(previousEncoded), previousEncoded));
        PlayerDataView remote = view(5L, NODE_A, "3".repeat(64), data("bad-remote-v5"));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, marker,
                SESSION_EPOCH, true, 5);

        assertFalse(outcome.filesRestored());
        assertEquals("local_preserved", outcome.fallback());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        verify(client).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
    }

    @Test
    void pendingMarkerIsNewerGuardProtectsNewerCaptureFromOlderPublish() throws Exception {
        byte[] data = data("newer-capture");
        writeLocal(data, null, null);
        String checksum = snapshotChecksum(data, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, checksum, NODE_A, true, false, true);

        assertTrue(LoomPlayerDataReplication.pendingMarkerIsNewer(dataFile, PLAYER, "0".repeat(64)));
        assertFalse(LoomPlayerDataReplication.pendingMarkerIsNewer(dataFile, PLAYER, checksum));

        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, checksum, NODE_A, true, false, false);
        assertFalse(LoomPlayerDataReplication.pendingMarkerIsNewer(dataFile, PLAYER, "0".repeat(64)));
    }

    @Test
    void freshStartCleansOrphanStatsAdvancementsAndOldFileAfterBackup() throws Exception {
        byte[] stats = data("orphan-stats");
        byte[] advancements = data("orphan-adv");
        Files.write(statsFile, stats);
        Files.write(advancementsFile, advancements);
        Files.write(dataFile.resolveSibling(dataFile.getFileName() + "_old"), data("orphan-old"));
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        PlayerDataView remote = view(3L, NODE_A, "4".repeat(64), data("bad"));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5);

        assertEquals("fresh_start", outcome.fallback());
        assertFalse(Files.exists(dataFile));
        assertFalse(Files.exists(statsFile));
        assertFalse(Files.exists(advancementsFile));
        assertFalse(Files.exists(dataFile.resolveSibling(dataFile.getFileName() + "_old")));
        assertEquals(1, backupDirectories().size());
    }

    @Test
    void localPreservedRejectsUnreadableLocalData() throws Exception {
        Files.write(dataFile, new byte[0]);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        PlayerDataView remote = view(3L, NODE_A, "5".repeat(64), data("bad"));

        assertThrows(IOException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5));

        assertEquals(0, Files.size(dataFile));
    }

    @Test
    void quarantineRetentionPrunesOldSnapshotsAndOrphanProperties() throws Exception {
        for (int index = 0; index < 4; index++) {
            LoomPlayerDataReplication.quarantineSnapshot(dataFile, PLAYER,
                    view(1L + index, NODE_A, "6".repeat(64), data("quarantine-" + index)), "test", 2);
        }
        Path quarantine = LoomPlayerDataReplication.quarantineDirectory(dataFile);
        assertEquals(2, countFiles(quarantine, ".snapshot"));
        assertEquals(2, countFiles(quarantine, ".properties"));

        Files.writeString(quarantine.resolve(PLAYER + "-v99-orphan.properties"), "version=99\n");
        LoomPlayerDataReplication.quarantineSnapshot(dataFile, PLAYER,
                view(10L, NODE_A, "7".repeat(64), data("quarantine-new")), "test", 2);
        assertEquals(2, countFiles(quarantine, ".snapshot"));
        assertEquals(2, countFiles(quarantine, ".properties"));
    }

    private static String snapshotChecksum(byte[] data, byte[] stats, byte[] advancements) throws IOException {
        return LoomPlayerDataReplication.sha256Hex(
                LoomPlayerSnapshot.of(PLAYER, data, stats, advancements).encode());
    }

    private static PlayerDataRecordView recordView(long version, String checksum) {
        return new PlayerDataRecordView(2, PLAYER, version, NODE_A, NODE_A, SESSION_EPOCH, checksum, 1L,
                version > 1 ? version - 1 : 0, version > 1 ? "b".repeat(64) : "", REGION_WORLD, 100, 100);
    }

    private static long countFiles(Path directory, String suffix) throws IOException {
        try (Stream<Path> stream = Files.list(directory)) {
            return stream.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(suffix)).count();
        }
    }

    private void assertInvalid(String reason) throws IOException {
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.INVALID, marker.state());
        assertEquals(reason, marker.reason());
    }

    private void writeLocal(byte[] data, byte[] stats, byte[] advancements) throws IOException {
        Files.write(dataFile, data);
        if (stats == null) {
            Files.deleteIfExists(statsFile);
        } else {
            Files.write(statsFile, stats);
        }
        if (advancements == null) {
            Files.deleteIfExists(advancementsFile);
        } else {
            Files.write(advancementsFile, advancements);
        }
    }

    private void assertBackupContains(String expectedData) throws IOException {
        Path backups = LoomPlayerDataReplication.backupDirectory(dataFile);
        try (Stream<Path> stream = Files.list(backups)) {
            boolean found = false;
            for (Path entry : stream.toList()) {
                Path backedData = entry.resolve(dataFile.getFileName());
                if (Files.isRegularFile(backedData) && new String(Files.readAllBytes(backedData), StandardCharsets.UTF_8).equals(expectedData)) {
                    found = true;
                }
            }
            assertTrue(found, "no backup under " + backups + " contained " + expectedData);
        }
    }

    private List<Path> backupDirectories() throws IOException {
        Path backups = LoomPlayerDataReplication.backupDirectory(dataFile);
        if (!Files.exists(backups)) {
            return List.of();
        }
        try (Stream<Path> stream = Files.list(backups)) {
            return stream.filter(Files::isDirectory).sorted(Comparator.naturalOrder()).toList();
        }
    }

    private void assertQuarantineContains(byte[] expected) throws IOException {
        Path quarantine = LoomPlayerDataReplication.quarantineDirectory(dataFile);
        try (Stream<Path> stream = Files.list(quarantine)) {
            boolean found = false;
            for (Path entry : stream.toList()) {
                if (entry.getFileName().toString().endsWith(".snapshot")
                        && java.util.Arrays.equals(Files.readAllBytes(entry), expected)) {
                    found = true;
                }
            }
            assertTrue(found, "no quarantined snapshot under " + quarantine);
        }
    }

    @Test
    void restoreForLoginPendingLocalMarkerSkipsOldRemote() throws Exception {
        byte[] newData = data("new-local-data");
        writeLocal(newData, null, null);
        String localChecksum = snapshotChecksum(newData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, localChecksum, NODE_A, false, false, true);
        byte[] oldEncoded = LoomPlayerSnapshot.of(PLAYER, data("old-data"), null, null).encode();
        PlayerDataView remote = view(4L, NODE_A, LoomPlayerDataReplication.sha256Hex(oldEncoded), oldEncoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, false);
        try {
            CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
            future.get(5, TimeUnit.SECONDS);
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(newData, Files.readAllBytes(dataFile));
    }

    @Test
    void restoreForLoginRestoresGoodRemoteAndWritesMarker() throws Exception {
        byte[] oldData = data("old-data");
        writeLocal(oldData, null, null);
        byte[] newData = data("new-data");
        byte[] newStats = data("new-stats");
        byte[] newAdvancements = data("new-adv");
        byte[] encoded = LoomPlayerSnapshot.of(PLAYER, newData, newStats, newAdvancements).encode();
        PlayerDataView remote = view(2L, NODE_A, LoomPlayerDataReplication.sha256Hex(encoded), encoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, false);
        try {
            CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
            future.get(5, TimeUnit.SECONDS);
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(newData, Files.readAllBytes(dataFile));
        assertArrayEquals(newStats, Files.readAllBytes(statsFile));
        assertArrayEquals(newAdvancements, Files.readAllBytes(advancementsFile));
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertEquals(2L, marker.applied().version());
        assertFalse(marker.applied().pending());
    }

    @Test
    void restoreForLoginLocalConflictFailsClosedByDefault() throws Exception {
        byte[] localData = data("local-v5");
        writeLocal(localData, null, null);
        String localChecksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, localChecksum, NODE_A, false, false, false);
        byte[] remoteEncoded = LoomPlayerSnapshot.of(PLAYER, data("remote-v5"), null, null).encode();
        PlayerDataView remote = view(5L, NODE_A, LoomPlayerDataReplication.sha256Hex(remoteEncoded), remoteEncoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, false);
        try {
            assertThrows(ExecutionException.class, () -> {
                CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
                try {
                    future.get(5, TimeUnit.SECONDS);
                } catch (ExecutionException failure) {
                    throw failure;
                }
            });
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void restoreForLoginInvalidMarkerAtRemoteVersionFailsClosedAndPreservesLocal() throws Exception {
        byte[] localData = data("local-ahead-or-corrupt");
        writeLocal(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, "0".repeat(64), NODE_A, false, false, false);
        byte[] remoteEncoded = LoomPlayerSnapshot.of(PLAYER, data("remote-v5"), null, null).encode();
        PlayerDataView remote = view(5L, NODE_A, LoomPlayerDataReplication.sha256Hex(remoteEncoded), remoteEncoded);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, true);
        try {
            assertThrows(ExecutionException.class, () -> {
                CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
                future.get(5, TimeUnit.SECONDS);
            });
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void pendingMarkerBaseZeroDoesNotOverrideAnotherOwnerV1() throws Exception {
        byte[] localData = data("S_A");
        writeLocal(localData, null, null);
        String localChecksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 0L, localChecksum, NODE_A, false, false, true);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertEquals(0L, marker.applied().version());
        assertTrue(marker.applied().pending());

        byte[] remoteEncoded = LoomPlayerSnapshot.of(PLAYER, data("S_B"), null, null).encode();
        PlayerDataView remote = view(1L, NODE_B, LoomPlayerDataReplication.sha256Hex(remoteEncoded), remoteEncoded);
        assertEquals(LoomPlayerDataReplication.RestoreDecision.LOCAL_PENDING_CONFLICT,
                LoomPlayerDataReplication.decideRestore(marker, remote));

        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, true);
        try {
            assertThrows(ExecutionException.class, () -> {
                CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
                future.get(5, TimeUnit.SECONDS);
            });
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void pendingMarkerBaseZeroSameRemoteChecksumUpdatesMarker() throws Exception {
        byte[] localData = data("S_A");
        writeLocal(localData, null, null);
        String localChecksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 0L, localChecksum, NODE_A, false, false, true);
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        PlayerDataView matching = view(1L, NODE_A, localChecksum, data("placeholder"));
        assertEquals(LoomPlayerDataReplication.RestoreDecision.UPDATE_MARKER_AND_SKIP,
                LoomPlayerDataReplication.decideRestore(marker, matching));
    }

    @Test
    void skipAppliedRevalidatesOwnershipBeforeRecordOwnership() throws Exception {
        byte[] localData = data("local-v2");
        writeLocal(localData, null, null);
        String checksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 2L, checksum, NODE_A, false, false, false);
        PlayerDataView remote = view(2L, NODE_A, checksum, data("placeholder"));
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH),
                activeSession(NODE_B, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, false);
        try {
            assertThrows(ExecutionException.class, () -> {
                CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
                future.get(5, TimeUnit.SECONDS);
            });
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER).state());
    }

    @Test
    void updateMarkerSkipRevalidatesOwnershipBeforeWritingMarker() throws Exception {
        byte[] localData = data("local-pending");
        writeLocal(localData, null, null);
        String checksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 4L, checksum, NODE_A, false, false, true);
        PlayerDataView remote = view(5L, NODE_A, checksum, data("placeholder"));
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH),
                activeSession(NODE_B, SESSION_EPOCH));
        when(client.getPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(remote);
        installRuntime(client, true);
        try {
            assertThrows(ExecutionException.class, () -> {
                CompletableFuture<Void> future = LoomPlayerDataReplication.restoreForLogin(fileServer(), PLAYER);
                future.get(5, TimeUnit.SECONDS);
            });
        } finally {
            LoomPlayerDataReplication.closeRuntime();
        }
        LoomPlayerDataReplication.MarkerCheck marker = LoomPlayerDataReplication.inspectMarker(
                dataFile, statsFile, advancementsFile, PLAYER);
        assertEquals(LoomPlayerDataReplication.MarkerState.VALID, marker.state());
        assertTrue(marker.applied().pending());
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void clientInvalidRemoteWithInvalidLocalAheadFailsClosedWithoutPrevious() throws Exception {
        byte[] localData = data("local-ahead-or-corrupt");
        writeLocal(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 5L, "0".repeat(64), NODE_A, false, false, false);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                recordView(5L, "a".repeat(64)), NODE_A, SESSION_EPOCH, PlayerSessionView.State.ACTIVE));

        assertThrows(IllegalStateException.class, () -> LoomPlayerDataReplication.handleInvalidRemoteSnapshot(
                client, NODE_A, PLAYER, SESSION_EPOCH, dataFile, statsFile, advancementsFile, true, 5,
                new IllegalStateException("player data snapshot checksum mismatch")));

        verify(client, never()).getPreviousPlayerData(PLAYER, SESSION_EPOCH);
        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void clientInvalidRemoteWithPendingConflictFailsClosedWithoutPrevious() throws Exception {
        byte[] localData = data("S_A");
        writeLocal(localData, null, null);
        String checksum = snapshotChecksum(localData, null, null);
        LoomPlayerDataReplication.writeMarker(dataFile, PLAYER, 0L, checksum, NODE_A, false, false, true);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                recordView(1L, "b".repeat(64)), NODE_A, SESSION_EPOCH, PlayerSessionView.State.ACTIVE));

        assertThrows(IllegalStateException.class, () -> LoomPlayerDataReplication.handleInvalidRemoteSnapshot(
                client, NODE_A, PLAYER, SESSION_EPOCH, dataFile, statsFile, advancementsFile, true, 5,
                new IllegalStateException("player data snapshot checksum mismatch")));

        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void previousSnapshotWithUnsupportedFormatFailsClosed() throws Exception {
        byte[] localData = data("local-data");
        writeLocal(localData, null, null);
        byte[] badBytes = data("bad-current");
        PlayerDataView remote = view(3L, NODE_A, "c".repeat(64), badBytes);
        byte[] previousEncoded = LoomPlayerSnapshot.of(PLAYER, data("previous"), null, null).encode();
        byte[] incompatible = withFormatVersion(previousEncoded, 9);
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        stubOwned(client);
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(
                view(2L, NODE_B, LoomPlayerDataReplication.sha256Hex(incompatible), incompatible));

        assertThrows(IOException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5));

        assertArrayEquals(localData, Files.readAllBytes(dataFile));
    }

    @Test
    void takeoverDuringFreshCleanupLeavesOrphansIntact() throws Exception {
        Files.write(statsFile, data("orphan-stats"));
        Files.write(advancementsFile, data("orphan-adv"));
        Files.write(dataFile.resolveSibling(dataFile.getFileName() + "_old"), data("orphan-old"));
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH),
                activeSession(NODE_B, SESSION_EPOCH));
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        PlayerDataView remote = view(3L, NODE_A, "d".repeat(64), data("bad"));

        assertThrows(IllegalStateException.class, () -> LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, NODE_A, dataFile, statsFile, advancementsFile, remote, absentMarker(),
                SESSION_EPOCH, true, 5));

        assertTrue(Files.exists(statsFile));
        assertTrue(Files.exists(advancementsFile));
        assertTrue(Files.exists(dataFile.resolveSibling(dataFile.getFileName() + "_old")));
        assertFalse(Files.exists(LoomPlayerDataReplication.backupDirectory(dataFile)));
    }

    private static byte[] withFormatVersion(byte[] encoded, int version) throws Exception {
        byte[] copy = encoded.clone();
        copy[4] = (byte) version;
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(Arrays.copyOf(copy, copy.length - 32));
        System.arraycopy(digest, 0, copy, copy.length - 32, 32);
        return copy;
    }

    private MinecraftServer fileServer() throws ReflectiveOperationException {
        MinecraftServer server = mock(MinecraftServer.class);
        PlayerList players = mock(PlayerList.class);
        PlayerDataStorage storage = mock(PlayerDataStorage.class);
        when(server.getPlayerList()).thenReturn(players);
        when(storage.getPlayerDir()).thenReturn(dataFile.getParent().toFile());
        when(server.getWorldPath(LevelResource.PLAYER_STATS_DIR)).thenReturn(statsFile.getParent());
        when(server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR)).thenReturn(advancementsFile.getParent());
        Field playerIo = PlayerList.class.getField("playerIo");
        playerIo.setAccessible(true);
        playerIo.set(players, storage);
        return server;
    }

    private static void installRuntime(PlayerSessionClient client, boolean fallbackEnabled) throws ReflectiveOperationException {
        Constructor<LoomPlayerDataReplication> constructor = LoomPlayerDataReplication.class.getDeclaredConstructor(
                String.class, PlayerSessionClient.class, ExecutorService.class, ExecutorService.class,
                boolean.class, int.class);
        constructor.setAccessible(true);
        LoomPlayerDataReplication runtime = constructor.newInstance(NODE_A, client,
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor(), fallbackEnabled, 5);
        Field instance = LoomPlayerDataReplication.class.getDeclaredField("instance");
        instance.setAccessible(true);
        instance.set(null, runtime);
    }

    private static void stubOwned(PlayerSessionClient client) {
        when(client.query(PLAYER)).thenReturn(activeSession(NODE_A, SESSION_EPOCH));
    }

    private static PlayerSessionView activeSession(String owner, long epoch) {
        return new PlayerSessionView(1, PLAYER, epoch, owner, PlayerSessionView.State.ACTIVE,
                "", "", "", 0, "", 0, false);
    }

    private static LoomPlayerDataReplication.MarkerCheck absentMarker() {
        return new LoomPlayerDataReplication.MarkerCheck(
                LoomPlayerDataReplication.MarkerState.ABSENT, null, "marker_missing");
    }

    private static LoomPlayerDataReplication.MarkerCheck validMarker(long version, String checksum,
                                                                     String source, boolean pending) {
        return new LoomPlayerDataReplication.MarkerCheck(
                LoomPlayerDataReplication.MarkerState.VALID,
                new LoomPlayerDataReplication.AppliedVersion(version, checksum, source, pending), "ok");
    }

    private static byte[] data(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static PlayerDataView view(long version, String sourceNodeId, String checksum, byte[] snapshot) {
        return new PlayerDataView(2, PLAYER, version, sourceNodeId, sourceNodeId, SESSION_EPOCH,
                checksum, snapshot.length, version > 1 ? version - 1 : 0,
                version > 1 ? "b".repeat(64) : "", REGION_WORLD, 100, 100, snapshot);
    }
}

@Suite
@SelectClasses(LoomPlayerDataRestoreSafetyTest.class)
final class LoomPlayerDataRestoreSafetyTestSuite {
}
