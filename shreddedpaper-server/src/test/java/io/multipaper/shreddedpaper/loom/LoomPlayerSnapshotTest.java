package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomPlayerSnapshotTest {
    private static final UUID PLAYER_ID = UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7");
    private static final UUID OTHER_PLAYER_ID = UUID.fromString("3f2504e0-4f89-41d3-9a0c-0305e82c3301");

    private static final int MAGIC_BYTES = 4;
    private static final int VERSION_OFFSET = MAGIC_BYTES;
    private static final int FLAGS_OFFSET = MAGIC_BYTES + 1;
    private static final int UUID_OFFSET = MAGIC_BYTES + 2;
    private static final int FIRST_LENGTH_OFFSET = UUID_OFFSET + 16;
    private static final int CHECKSUM_BYTES = 32;

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void roundTripPreservesAllFieldsAndCopiesDefensively() throws Exception {
        byte[] playerData = bytes("player-data");
        byte[] stats = bytes("{\"stats\":{}}");
        byte[] advancements = bytes("{\"minecraft:story/root\":{}}");
        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.of(PLAYER_ID, playerData, stats, advancements);

        playerData[0] = 0;
        stats[0] = 0;
        advancements[0] = 0;
        assertArrayEquals(bytes("player-data"), snapshot.playerData());
        assertArrayEquals(bytes("{\"stats\":{}}"), snapshot.stats());
        assertArrayEquals(bytes("{\"minecraft:story/root\":{}}"), snapshot.advancements());

        byte[] accessorCopy = snapshot.playerData();
        accessorCopy[0] = 0;
        assertArrayEquals(bytes("player-data"), snapshot.playerData());

        byte[] encoded = snapshot.encode();
        LoomPlayerSnapshot decoded = LoomPlayerSnapshot.decode(encoded);
        assertEquals(PLAYER_ID, decoded.playerId());
        assertEquals(snapshot, decoded);
        assertEquals(snapshot.hashCode(), decoded.hashCode());
        assertArrayEquals(snapshot.checksum(), decoded.checksum());
        assertEquals(CHECKSUM_BYTES, decoded.checksum().length);
        assertArrayEquals(encoded, decoded.encode());
    }

    @Test
    void missingStatsAndAdvancementsRoundTripAsExplicitEmptyState() throws Exception {
        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.of(PLAYER_ID, bytes("player-data"), null, null);
        LoomPlayerSnapshot decoded = LoomPlayerSnapshot.decode(snapshot.encode());

        assertEquals(snapshot, decoded);
        assertEquals(null, decoded.stats());
        assertEquals(null, decoded.advancements());
        assertEquals(PLAYER_ID, decoded.playerId());
    }

    @Test
    void decodeRejectsTruncatedOversizeAndTrailingPayloads() throws Exception {
        byte[] encoded = sample().encode();
        for (int length : new int[] { 0, 1, MAGIC_BYTES, VERSION_OFFSET, UUID_OFFSET, FIRST_LENGTH_OFFSET,
                encoded.length - CHECKSUM_BYTES, encoded.length - 1 }) {
            assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(Arrays.copyOf(encoded, length)),
                    "truncation at " + length + " bytes must be rejected");
        }
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(new byte[LoomPlayerSnapshot.MAX_ENCODED_BYTES + 1]));

        byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(trailing));
    }

    @Test
    void encodedPayloadIsBoundedByTheSixteenMiBSessionSnapshotLimit() throws Exception {
        assertEquals(16 * 1024 * 1024, LoomPlayerSnapshot.MAX_ENCODED_BYTES);

        byte[] halfBudget = new byte[8 * 1024 * 1024];
        halfBudget[0] = 1;
        LoomPlayerSnapshot overBudget = LoomPlayerSnapshot.of(PLAYER_ID, halfBudget, halfBudget, null);
        IOException failure = assertThrows(IOException.class, overBudget::encode);
        assertTrue(failure.getMessage().contains("16 MiB"), failure.getMessage());

        LoomPlayerSnapshot underBudget = sample();
        byte[] encoded = underBudget.encode();
        assertTrue(encoded.length <= LoomPlayerSnapshot.MAX_ENCODED_BYTES);
        assertEquals(underBudget, LoomPlayerSnapshot.decode(encoded));

        IOException decodeFailure = assertThrows(IOException.class,
                () -> LoomPlayerSnapshot.decode(new byte[LoomPlayerSnapshot.MAX_ENCODED_BYTES + 1]));
        assertTrue(decodeFailure.getMessage().contains("16 MiB"), decodeFailure.getMessage());
    }

    @Test
    void decodeRejectsWrongVersionUnknownFlagsAndMissingPlayerData() throws Exception {
        byte[] wrongVersion = resign(patch(sample().encode(), VERSION_OFFSET, 2));
        IOException versionFailure = assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(wrongVersion));
        assertTrue(versionFailure.getMessage().contains("version"), versionFailure.getMessage());

        byte[] unknownFlags = resign(patch(sample().encode(), FLAGS_OFFSET, 0x80));
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(unknownFlags));

        byte[] missingPlayerDataFlag = resign(patch(sample().encode(), FLAGS_OFFSET, 0));
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(missingPlayerDataFlag));

        byte[] zeroLengthStats = resign(writeInt(patch(sample().encode(), FIRST_LENGTH_OFFSET, 0), 0));
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(zeroLengthStats));
    }

    @Test
    void decodeRejectsUuidMismatchAndZeroUuid() throws Exception {
        byte[] encoded = sample().encode();
        assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(encoded, OTHER_PLAYER_ID));
        assertEquals(PLAYER_ID, LoomPlayerSnapshot.decode(encoded, PLAYER_ID).playerId());

        byte[] zeroedUuid = encoded.clone();
        Arrays.fill(zeroedUuid, UUID_OFFSET, UUID_OFFSET + 16, (byte) 0);
        byte[] zeroUuidPayload = resign(zeroedUuid);
        IOException failure = assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(zeroUuidPayload));
        assertTrue(failure.getMessage().contains("zero UUID"), failure.getMessage());

        assertThrows(IllegalArgumentException.class,
                () -> LoomPlayerSnapshot.of(new UUID(0L, 0L), bytes("player-data"), null, null));
    }

    @Test
    void decodeRejectsChecksumMismatchAndForgedLengths() throws Exception {
        byte[] encoded = sample().encode();
        byte[] tampered = encoded.clone();
        tampered[FIRST_LENGTH_OFFSET + 4] ^= 0x01;
        IOException checksumFailure = assertThrows(IOException.class, () -> LoomPlayerSnapshot.decode(tampered));
        assertTrue(checksumFailure.getMessage().contains("checksum"), checksumFailure.getMessage());

        byte[] forgedLength = writeInt(encoded, LoomPlayerSnapshot.MAX_FILE_BYTES + 1);
        IOException forgedFailure = assertThrows(IOException.class,
                () -> LoomPlayerSnapshot.decode(resign(forgedLength)));
        assertTrue(forgedFailure.getMessage().contains("limit"), forgedFailure.getMessage());

        assertThrows(IllegalArgumentException.class, () -> LoomPlayerSnapshot.of(PLAYER_ID,
                new byte[LoomPlayerSnapshot.MAX_FILE_BYTES + 1], null, null));
        assertThrows(IllegalArgumentException.class,
                () -> LoomPlayerSnapshot.of(PLAYER_ID, new byte[0], null, null));
    }

    @Test
    void constructorRejectsMismatchedChecksumAndNullStatsShowAsAbsent() {
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerSnapshot(PLAYER_ID, bytes("player-data"), null, null, new byte[CHECKSUM_BYTES]));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerSnapshot(PLAYER_ID, bytes("player-data"), null, null, null));

        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.of(PLAYER_ID, bytes("player-data"), null, null);
        assertNotEquals(snapshot, LoomPlayerSnapshot.of(PLAYER_ID, bytes("player-data"), bytes("{}"), null));
    }

    @Test
    void captureFromFilesUsesExplicitEmptyStateForMissingOptionalFiles(@TempDir Path directory) throws Exception {
        Path playerData = directory.resolve("player.dat");
        Path stats = directory.resolve("stats.json");
        Path advancements = directory.resolve("advancements.json");
        Files.write(playerData, bytes("player-data"));

        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, playerData, stats, advancements);
        assertArrayEquals(bytes("player-data"), snapshot.playerData());
        assertEquals(null, snapshot.stats());
        assertEquals(null, snapshot.advancements());
        assertEquals(snapshot, LoomPlayerSnapshot.decode(snapshot.encode()));

        Files.write(stats, new byte[0]);
        assertThrows(IOException.class,
                () -> LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, playerData, stats, advancements));
        Files.delete(stats);
        Files.delete(playerData);
        assertThrows(IOException.class,
                () -> LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, playerData, stats, advancements));
        assertThrows(IllegalArgumentException.class,
                () -> LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, playerData, playerData, advancements));
    }

    @Test
    void restoreOverwritesOldFilesDeletesAbsentOnesAndIsIdempotent(@TempDir Path directory) throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("target");
        Files.createDirectories(source);
        Files.createDirectories(target);
        Path sourcePlayerData = source.resolve("player.dat");
        Path sourceStats = source.resolve("stats.json");
        Path sourceAdvancements = source.resolve("advancements.json");
        Files.write(sourcePlayerData, bytes("new-player-data"));
        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, sourcePlayerData, sourceStats, sourceAdvancements);

        Path targetPlayerData = target.resolve("player.dat");
        Path targetStats = target.resolve("stats.json");
        Path targetAdvancements = target.resolve("advancements.json");
        Files.write(targetPlayerData, bytes("old-player-data"));
        Files.write(targetPlayerData.resolveSibling("player.dat_old"), bytes("even-older-player-data"));
        Files.write(targetStats, bytes("old-stats"));
        Files.write(targetAdvancements, bytes("old-advancements"));

        snapshot.restore(targetPlayerData, targetStats, targetAdvancements);
        assertArrayEquals(bytes("new-player-data"), Files.readAllBytes(targetPlayerData));
        assertFalse(Files.exists(targetStats));
        assertFalse(Files.exists(targetAdvancements));
        assertFalse(Files.exists(targetPlayerData.resolveSibling("player.dat_old")));
        try (Stream<Path> files = Files.list(target)) {
            assertTrue(files.noneMatch(path -> path.getFileName().toString().startsWith(".loom-player-snapshot-")));
        }

        snapshot.restore(targetPlayerData, targetStats, targetAdvancements);
        assertArrayEquals(bytes("new-player-data"), Files.readAllBytes(targetPlayerData));
        assertFalse(Files.exists(targetStats));
    }

    @Test
    void restoreWritesPresentOptionalFilesAndSurvivesRetryAfterPartialFailure(@TempDir Path directory) throws Exception {
        Path source = directory.resolve("source");
        Path target = directory.resolve("target");
        Files.createDirectories(source);
        Files.createDirectories(target);
        Path sourcePlayerData = source.resolve("player.dat");
        Path sourceStats = source.resolve("stats.json");
        Path sourceAdvancements = source.resolve("advancements.json");
        Files.write(sourcePlayerData, bytes("new-player-data"));
        Files.write(sourceStats, bytes("new-stats"));
        Files.write(sourceAdvancements, bytes("new-advancements"));
        LoomPlayerSnapshot snapshot = LoomPlayerSnapshot.captureFromFiles(PLAYER_ID, sourcePlayerData, sourceStats, sourceAdvancements);

        Path targetPlayerData = target.resolve("player.dat");
        Path targetStats = target.resolve("stats.json");
        Path targetAdvancements = target.resolve("advancements.json");
        Files.createDirectories(targetStats);

        IOException failure = assertThrows(IOException.class,
                () -> snapshot.restore(targetPlayerData, targetStats, targetAdvancements));
        assertTrue(failure.getMessage().contains("not"), failure.getMessage());
        assertTrue(failure.getSuppressed().length >= 1);
        assertArrayEquals(bytes("new-player-data"), Files.readAllBytes(targetPlayerData));
        assertArrayEquals(bytes("new-advancements"), Files.readAllBytes(targetAdvancements));

        Files.delete(targetStats);
        assertDoesNotThrow(() -> snapshot.restore(targetPlayerData, targetStats, targetAdvancements));
        assertArrayEquals(bytes("new-stats"), Files.readAllBytes(targetStats));
        assertArrayEquals(bytes("new-advancements"), Files.readAllBytes(targetAdvancements));

        assertThrows(IllegalArgumentException.class,
                () -> snapshot.restore(targetPlayerData, targetPlayerData, targetAdvancements));
    }

    @Test
    void asyncPlayerSavesAreRejectedBeforeAnyCapture() {
        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerSnapshot.requireSynchronousPlayerSaves(true));
        assertTrue(failure.getMessage().contains("writePlayerSavesAsync"), failure.getMessage());
        assertDoesNotThrow(() -> LoomPlayerSnapshot.requireSynchronousPlayerSaves(false));
    }

    private static LoomPlayerSnapshot sample() {
        return LoomPlayerSnapshot.of(PLAYER_ID, bytes("player-data"), bytes("{\"stats\":{}}"),
                bytes("{\"minecraft:story/root\":{}}"));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] patch(byte[] encoded, int offset, int value) {
        byte[] result = encoded.clone();
        result[offset] = (byte) value;
        return result;
    }

    /** Overwrites the first file-length field and re-signs the payload. */
    private static byte[] writeInt(byte[] encoded, int value) {
        byte[] result = encoded.clone();
        result[FIRST_LENGTH_OFFSET] = (byte) (value >>> 24);
        result[FIRST_LENGTH_OFFSET + 1] = (byte) (value >>> 16);
        result[FIRST_LENGTH_OFFSET + 2] = (byte) (value >>> 8);
        result[FIRST_LENGTH_OFFSET + 3] = (byte) value;
        return result;
    }

    /** Recomputes the trailing SHA-256 after a deliberate field patch. */
    private static byte[] resign(byte[] encoded) throws Exception {
        byte[] body = Arrays.copyOf(encoded, encoded.length - CHECKSUM_BYTES);
        byte[] checksum = MessageDigest.getInstance("SHA-256").digest(body);
        byte[] result = Arrays.copyOf(body, encoded.length);
        System.arraycopy(checksum, 0, result, body.length, CHECKSUM_BYTES);
        return result;
    }
}

/**
 * The repository test task only scans {@code *TestSuite} class files, so this suite lives in the
 * same source file as {@link LoomPlayerSnapshotTest} instead of editing a shared suite.
 */
@Suite
@SelectClasses(LoomPlayerSnapshotTest.class)
final class LoomPlayerSnapshotTestSuite {
}
