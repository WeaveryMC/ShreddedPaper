package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.PlayerDataView;
import mc.weavery.loom.region.PlayerSessionClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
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
                PLAYER, mock(PlayerSessionClient.class), dataFile, statsFile, advancementsFile, remote,
                SESSION_EPOCH, true, 5);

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
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH)).thenReturn(previous);
        byte[] badBytes = data("not-a-snapshot");
        PlayerDataView remote = view(3L, NODE_A, "c".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, true, 5);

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
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "d".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, true, 5);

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
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));
        byte[] badBytes = data("bad");
        PlayerDataView remote = view(3L, NODE_A, "e".repeat(64), badBytes);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, true, 5);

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
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, false, 5));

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
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenThrow(new StatusRuntimeException(Status.NOT_FOUND));

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, true, 5);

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
        when(client.getPreviousPlayerData(PLAYER, SESSION_EPOCH))
                .thenReturn(view(2L, NODE_B, "1".repeat(64), badPrevious));
        PlayerDataView remote = view(3L, NODE_A, "2".repeat(64), badCurrent);

        LoomPlayerDataReplication.RestoreOutcome outcome = LoomPlayerDataReplication.restoreRemoteSnapshot(
                PLAYER, client, dataFile, statsFile, advancementsFile, remote, SESSION_EPOCH, true, 5);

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
