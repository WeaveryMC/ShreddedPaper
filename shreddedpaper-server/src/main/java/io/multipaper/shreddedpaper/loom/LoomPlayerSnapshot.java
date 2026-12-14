package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.PlayerAdvancements;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.stats.ServerStatsCounter;
import net.minecraft.world.level.storage.LevelResource;
import net.minecraft.world.level.storage.PlayerDataStorage;
import org.spigotmc.SpigotConfig;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable snapshot of the three per-player files a 26.3 server persists for one real player:
 *
 * <ul>
 *   <li>{@code players/data/<uuid>.dat} owned by {@link PlayerDataStorage},</li>
 *   <li>{@code players/stats/<uuid>.json} owned by {@link ServerStatsCounter},</li>
 *   <li>{@code players/advancements/<uuid>.json} owned by {@link PlayerAdvancements}.</li>
 * </ul>
 *
 * <p>The snapshot stores the exact file bytes, not decoded NBT/JSON: decoding would add version
 * conversion on the source node and would make an A -&gt; B migration depend on registry state. The
 * bytes are copied into and out of this record, so neither a caller nor the source files can mutate
 * a snapshot after capture. The {@code checksum} is a SHA-256 over the canonical encoded payload
 * (magic, format version, presence flags, player UUID and the length-prefixed file bytes).</p>
 *
 * <p>The encoded payload is capped at 16 MiB, the session authority's total snapshot budget. A
 * capture whose three files would not fit that transfer budget is rejected by {@link #encode()};
 * it is never silently truncated or split.</p>
 *
 * <p>Missing {@code stats} and {@code advancements} files are represented explicitly by a
 * {@code null} array component and a cleared presence flag in the encoded payload. Player data is
 * mandatory: a player without a durable player-data file cannot be migrated by this snapshot.
 * Restoring a snapshot with a {@code null} component deletes the target file instead of leaving an
 * older version behind.</p>
 *
 * <p>The three files are <b>not</b> an atomic transaction. {@link #restore(Path, Path, Path)} replaces
 * them one at a time with per-file atomic renames and verifies each result; a caller may only admit
 * the player on the destination node (join/transfer completion) after {@code restore} returns
 * normally. If a restore step fails, the same immutable snapshot can simply be restored again:
 * every write is idempotent, so a retry converges to the snapshot state.</p>
 */
public record LoomPlayerSnapshot(
        UUID playerId,
        byte[] playerData,
        byte[] stats,
        byte[] advancements,
        byte[] checksum
) {
    static final int FORMAT_VERSION = 1;
    static final int MAX_FILE_BYTES = 16 * 1024 * 1024;
    /** Session-authority budget for one complete encoded snapshot. */
    static final int MAX_ENCODED_BYTES = 16 * 1024 * 1024;
    private static final int MAGIC = 0x4C50534E; // "LPSN"
    private static final int CHECKSUM_BYTES = 32;
    private static final int FLAG_PLAYER_DATA = 1;
    private static final int FLAG_STATS = 1 << 1;
    private static final int FLAG_ADVANCEMENTS = 1 << 2;
    private static final int KNOWN_FLAGS = FLAG_PLAYER_DATA | FLAG_STATS | FLAG_ADVANCEMENTS;

    public LoomPlayerSnapshot {
        if (playerId == null) {
            throw new IllegalArgumentException("a player UUID is required");
        }
        if (playerId.getMostSignificantBits() == 0L && playerId.getLeastSignificantBits() == 0L) {
            throw new IllegalArgumentException("the zero UUID cannot identify a player snapshot");
        }
        playerData = requirePresent("player data", playerData).clone();
        stats = copyOptional("stats", stats);
        advancements = copyOptional("advancements", advancements);
        if (checksum == null || checksum.length != CHECKSUM_BYTES) {
            throw new IllegalArgumentException("a " + CHECKSUM_BYTES + "-byte checksum is required");
        }
        checksum = checksum.clone();
        byte[] computed = computeChecksum(playerId, playerData, stats, advancements);
        if (!MessageDigest.isEqual(computed, checksum)) {
            throw new IllegalArgumentException("the snapshot checksum does not match its payload");
        }
    }

    /** Creates a snapshot, computing its checksum from the exact payload. */
    public static LoomPlayerSnapshot of(UUID playerId, byte[] playerData, byte[] stats, byte[] advancements) {
        if (playerId == null) {
            throw new IllegalArgumentException("a player UUID is required");
        }
        return new LoomPlayerSnapshot(playerId, playerData, stats, advancements,
                computeChecksum(playerId, playerData, stats, advancements));
    }

    /**
     * Captures the three live per-player files of {@code player} on the calling (already frozen)
     * Region thread.
     *
     * <p>Contract: the caller has frozen the Region that owns this player so that no gameplay tick
     * can change its player data, stats or advancements while this method runs, and no other save
     * of this player is in flight. The three paths must be the exact paths the live server uses for
     * this UUID; mismatches are rejected instead of silently snapshotting an unrelated file.</p>
     *
     * <p>The method invokes {@link PlayerDataStorage#save(net.minecraft.world.entity.player.Player)},
     * {@link ServerStatsCounter#save()} and {@link PlayerAdvancements#save()} synchronously, then
     * reads the files. Async player-data writes are impossible to observe reliably: when
     * {@code optimizations.writePlayerSavesAsync} is enabled (the default) this method rejects the
     * capture outright, because waiting for or guessing the async worker completion could mix an
     * older in-flight write into the snapshot. Disable async player saves before capturing.</p>
     *
     * <p>The vanilla save methods swallow their own exceptions, so a successful return is evidence
     * that the files were read after the synchronous saves ran, not that the storage layer reported
     * success. A missing player-data file after the save is a hard error; a missing stats or
     * advancements file is captured as the explicit {@code null} empty state.</p>
     *
     * @throws IllegalStateException if async player saves are enabled, saving is disabled, or the
     *                               configuration is unavailable
     * @throws IllegalArgumentException if a path is not the live server path for this player
     * @throws IOException if a required file is missing or a file cannot be read
     */
    public static LoomPlayerSnapshot capture(ServerPlayer player, Path playerDataFile, Path statsFile,
                                             Path advancementsFile) throws IOException {
        Objects.requireNonNull(player, "player");
        Objects.requireNonNull(playerDataFile, "playerDataFile");
        Objects.requireNonNull(statsFile, "statsFile");
        Objects.requireNonNull(advancementsFile, "advancementsFile");
        ShreddedPaperConfiguration configuration = ShreddedPaperConfiguration.get();
        if (configuration == null || configuration.optimizations == null) {
            throw new IllegalStateException("ShreddedPaper configuration is not loaded");
        }
        requireSynchronousPlayerSaves(configuration.optimizations.writePlayerSavesAsync);
        if (SpigotConfig.disablePlayerDataSaving) {
            throw new IllegalStateException("players.disable-saving prevents capturing player data");
        }
        if (SpigotConfig.disableStatSaving || SpigotConfig.disableAdvancementSaving) {
            throw new IllegalStateException("statistics or advancement saving is disabled; their files would not reflect live state");
        }
        MinecraftServer server = player.level().getServer();
        UUID playerId = player.getUUID();
        PlayerDataStorage storage = server.getPlayerList().playerIo;
        requireCanonicalPath("player data", storage.getPlayerDir().toPath().resolve(playerId + ".dat"), playerDataFile);
        requireCanonicalPath("stats", server.getWorldPath(LevelResource.PLAYER_STATS_DIR).resolve(playerId + ".json"), statsFile);
        requireCanonicalPath("advancements", server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR).resolve(playerId + ".json"), advancementsFile);
        ServerStatsCounter playerStats = player.getStats();
        PlayerAdvancements playerAdvancements = player.getAdvancements();
        if (playerStats == null || playerAdvancements == null) {
            throw new IllegalStateException("player " + playerId + " has no live stats or advancements component");
        }
        storage.save(player);
        playerStats.save();
        playerAdvancements.save();
        return captureFromFiles(playerId, playerDataFile, statsFile, advancementsFile);
    }

    /**
     * Reads an already-settled set of files without invoking any save. This is the read-only half of
     * {@link #capture(ServerPlayer, Path, Path, Path)}; it is package-visible so focused tests can
     * exercise the file semantics without a live server.
     */
    static LoomPlayerSnapshot captureFromFiles(UUID playerId, Path playerDataFile, Path statsFile,
                                               Path advancementsFile) throws IOException {
        Objects.requireNonNull(playerId, "playerId");
        Objects.requireNonNull(playerDataFile, "playerDataFile");
        Objects.requireNonNull(statsFile, "statsFile");
        Objects.requireNonNull(advancementsFile, "advancementsFile");
        requireDistinctPaths(playerDataFile, statsFile, advancementsFile);
        byte[] playerData = readRequiredFile(playerDataFile, "player data");
        byte[] stats = readOptionalFile(statsFile, "stats");
        byte[] advancements = readOptionalFile(advancementsFile, "advancements");
        return of(playerId, playerData, stats, advancements);
    }

    /**
     * Rejects capture when async player-data writes are enabled. Synchronous saves are mandatory: an
     * async write cannot be drained or observed without waiting for undocumented worker state.
     */
    static void requireSynchronousPlayerSaves(boolean writePlayerSavesAsync) {
        if (writePlayerSavesAsync) {
            throw new IllegalStateException("player snapshot capture requires optimizations.writePlayerSavesAsync=false;"
                    + " an async player-data save cannot be drained deterministically");
        }
    }

    /**
     * Encodes this snapshot into the versioned transfer payload, bounded to 16 MiB in total. The
     * checksum is appended over the preceding bytes so a truncated or modified payload is rejected
     * by {@link #decode}.
     */
    public byte[] encode() throws IOException {
        byte[] body = encodeBody(this.playerId, this.playerData, this.stats, this.advancements);
        if (body.length + CHECKSUM_BYTES > MAX_ENCODED_BYTES) {
            throw new IOException("player snapshot payload exceeds the 16 MiB total session-authority limit");
        }
        byte[] encoded = Arrays.copyOf(body, body.length + CHECKSUM_BYTES);
        System.arraycopy(sha256(body), 0, encoded, body.length, CHECKSUM_BYTES);
        return encoded;
    }

    /** Decodes a snapshot and verifies its magic, version, bounds, UUID and SHA-256 checksum. */
    public static LoomPlayerSnapshot decode(byte[] encoded) throws IOException {
        return decode(encoded, null);
    }

    /**
     * Decodes a snapshot and additionally requires the payload to belong to
     * {@code expectedPlayerId}, so a migration cannot apply another player's bytes.
     */
    public static LoomPlayerSnapshot decode(byte[] encoded, UUID expectedPlayerId) throws IOException {
        if (encoded == null || encoded.length <= CHECKSUM_BYTES) {
            throw new IOException("player snapshot payload is empty or truncated");
        }
        if (encoded.length > MAX_ENCODED_BYTES) {
            throw new IOException("player snapshot payload exceeds the 16 MiB total session-authority limit");
        }
        int bodyLength = encoded.length - CHECKSUM_BYTES;
        byte[] checksum = Arrays.copyOfRange(encoded, bodyLength, encoded.length);
        if (!MessageDigest.isEqual(sha256(Arrays.copyOf(encoded, bodyLength)), checksum)) {
            throw new IOException("player snapshot checksum mismatch");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded, 0, bodyLength))) {
            int magic = input.readInt();
            if (magic != MAGIC) {
                throw new IOException("not a player snapshot payload");
            }
            int version = input.readUnsignedByte();
            if (version != FORMAT_VERSION) {
                throw new IOException("unsupported player snapshot format version " + version
                        + "; this server only supports version " + FORMAT_VERSION);
            }
            int flags = input.readUnsignedByte();
            if ((flags & ~KNOWN_FLAGS) != 0) {
                throw new IOException("player snapshot has unknown presence flags 0x" + Integer.toHexString(flags));
            }
            if ((flags & FLAG_PLAYER_DATA) == 0) {
                throw new IOException("player snapshot is missing its mandatory player data file");
            }
            long mostSignificantBits = input.readLong();
            long leastSignificantBits = input.readLong();
            UUID playerId = new UUID(mostSignificantBits, leastSignificantBits);
            if (playerId.getMostSignificantBits() == 0L && playerId.getLeastSignificantBits() == 0L) {
                throw new IOException("player snapshot has the zero UUID");
            }
            if (expectedPlayerId != null && !expectedPlayerId.equals(playerId)) {
                throw new IOException("player snapshot belongs to " + playerId + " instead of " + expectedPlayerId);
            }
            byte[] playerData = readFile(input, "player data");
            byte[] stats = (flags & FLAG_STATS) != 0 ? readFile(input, "stats") : null;
            byte[] advancements = (flags & FLAG_ADVANCEMENTS) != 0 ? readFile(input, "advancements") : null;
            if (input.available() != 0) {
                throw new IOException("player snapshot payload has trailing bytes");
            }
            try {
                return new LoomPlayerSnapshot(playerId, playerData, stats, advancements, checksum);
            } catch (IllegalArgumentException exception) {
                throw new IOException("invalid player snapshot payload: " + exception.getMessage(), exception);
            }
        }
    }

    /**
     * Restores this snapshot into the three destination files.
     *
     * <p>Each present file is written to a temporary sibling, forced to disk and atomically renamed
     * over the target. Each absent stats/advancements file is deleted, so an older version on the
     * destination cannot resurface. Restore is idempotent: writing the same snapshot again converges
     * to the same files, which makes retrying a partially failed restore safe. The old
     * {@code .dat_old} sibling of the player-data file is removed after the new file is in place,
     * because vanilla can fall back to that file when the main file is unreadable.</p>
     *
     * <p>This is not a transaction. Every step is attempted even when an earlier one failed, so the
     * caller can retry the same immutable snapshot and inspect the failure. The destination player
     * must not be loaded or online while restoring, and may only join after this method returns
     * normally.</p>
     */
    public void restore(Path playerDataFile, Path statsFile, Path advancementsFile) throws IOException {
        Objects.requireNonNull(playerDataFile, "playerDataFile");
        Objects.requireNonNull(statsFile, "statsFile");
        Objects.requireNonNull(advancementsFile, "advancementsFile");
        requireDistinctPaths(playerDataFile, statsFile, advancementsFile);
        List<IOException> failures = new ArrayList<>();
        attempt(failures, () -> {
            restorePresent(playerDataFile, this.playerData, "player data");
            deleteOldPlayerData(playerDataFile);
        });
        attempt(failures, () -> {
            if (this.stats == null) {
                deleteAbsent(statsFile, "stats");
            } else {
                restorePresent(statsFile, this.stats, "stats");
            }
        });
        attempt(failures, () -> {
            if (this.advancements == null) {
                deleteAbsent(advancementsFile, "advancements");
            } else {
                restorePresent(advancementsFile, this.advancements, "advancements");
            }
        });
        if (!failures.isEmpty()) {
            IOException failure = new IOException("player snapshot restore is incomplete; the three files are not"
                    + " an atomic transaction and the player must not join until a retry succeeds");
            for (IOException stepFailure : failures) {
                failure.addSuppressed(stepFailure);
            }
            throw failure;
        }
    }

    @Override
    public byte[] playerData() {
        return this.playerData.clone();
    }

    @Override
    public byte[] stats() {
        return this.stats == null ? null : this.stats.clone();
    }

    @Override
    public byte[] advancements() {
        return this.advancements == null ? null : this.advancements.clone();
    }

    @Override
    public byte[] checksum() {
        return this.checksum.clone();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof LoomPlayerSnapshot that)) {
            return false;
        }
        return this.playerId.equals(that.playerId)
                && Arrays.equals(this.playerData, that.playerData)
                && Arrays.equals(this.stats, that.stats)
                && Arrays.equals(this.advancements, that.advancements)
                && Arrays.equals(this.checksum, that.checksum);
    }

    @Override
    public int hashCode() {
        int result = this.playerId.hashCode();
        result = 31 * result + Arrays.hashCode(this.playerData);
        result = 31 * result + Arrays.hashCode(this.stats);
        result = 31 * result + Arrays.hashCode(this.advancements);
        result = 31 * result + Arrays.hashCode(this.checksum);
        return result;
    }

    @Override
    public String toString() {
        return "LoomPlayerSnapshot[playerId=" + this.playerId
                + ", playerData=" + this.playerData.length + " bytes"
                + ", stats=" + (this.stats == null ? "absent" : this.stats.length + " bytes")
                + ", advancements=" + (this.advancements == null ? "absent" : this.advancements.length + " bytes")
                + ", checksum=" + hex(this.checksum) + "]";
    }

    private static byte[] requirePresent(String label, byte[] data) {
        if (data == null) {
            throw new IllegalArgumentException(label + " bytes are required");
        }
        if (data.length == 0) {
            throw new IllegalArgumentException(label + " bytes must not be empty");
        }
        if (data.length > MAX_FILE_BYTES) {
            throw new IllegalArgumentException(label + " file is " + data.length + " bytes, over the "
                    + MAX_FILE_BYTES + "-byte limit");
        }
        return data;
    }

    private static byte[] copyOptional(String label, byte[] data) {
        return data == null ? null : requirePresent(label, data).clone();
    }

    private static byte[] computeChecksum(UUID playerId, byte[] playerData, byte[] stats, byte[] advancements) {
        return sha256(encodeBody(playerId, playerData, stats, advancements));
    }

    private static byte[] encodeBody(UUID playerId, byte[] playerData, byte[] stats, byte[] advancements) {
        int flags = FLAG_PLAYER_DATA;
        if (stats != null) {
            flags |= FLAG_STATS;
        }
        if (advancements != null) {
            flags |= FLAG_ADVANCEMENTS;
        }
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream output = new DataOutputStream(bytes)) {
                output.writeInt(MAGIC);
                output.writeByte(FORMAT_VERSION);
                output.writeByte(flags);
                output.writeLong(playerId.getMostSignificantBits());
                output.writeLong(playerId.getLeastSignificantBits());
                writeFile(output, playerData);
                if (stats != null) {
                    writeFile(output, stats);
                }
                if (advancements != null) {
                    writeFile(output, advancements);
                }
            }
            return bytes.toByteArray();
        } catch (IOException exception) {
            throw new IllegalStateException("cannot encode an in-memory player snapshot", exception);
        }
    }

    private static void writeFile(DataOutputStream output, byte[] data) throws IOException {
        output.writeInt(data.length);
        output.write(data);
    }

    private static byte[] readFile(DataInputStream input, String label) throws IOException {
        int length = input.readInt();
        if (length <= 0) {
            throw new IOException(label + " file is empty in the snapshot payload");
        }
        if (length > MAX_FILE_BYTES) {
            throw new IOException(label + " file is " + length + " bytes, over the " + MAX_FILE_BYTES + "-byte limit");
        }
        if (length > input.available()) {
            throw new IOException("player snapshot payload is truncated inside the " + label + " file");
        }
        byte[] data = new byte[length];
        input.readFully(data);
        return data;
    }

    private static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static String hex(byte[] data) {
        StringBuilder result = new StringBuilder(data.length * 2);
        for (byte value : data) {
            result.append(Character.forDigit((value >> 4) & 0xF, 16)).append(Character.forDigit(value & 0xF, 16));
        }
        return result.toString();
    }

    private static void requireCanonicalPath(String label, Path expected, Path actual) {
        Path canonicalExpected = expected.toAbsolutePath().normalize();
        Path canonicalActual = actual.toAbsolutePath().normalize();
        if (!canonicalExpected.equals(canonicalActual)) {
            throw new IllegalArgumentException(label + " path " + canonicalActual + " is not the live server path "
                    + canonicalExpected + " for this player");
        }
    }

    private static void requireDistinctPaths(Path playerDataFile, Path statsFile, Path advancementsFile) {
        Path playerData = playerDataFile.toAbsolutePath().normalize();
        Path stats = statsFile.toAbsolutePath().normalize();
        Path advancements = advancementsFile.toAbsolutePath().normalize();
        if (playerData.equals(stats) || playerData.equals(advancements) || stats.equals(advancements)) {
            throw new IllegalArgumentException("player data, stats and advancements must use distinct files");
        }
    }

    private static byte[] readRequiredFile(Path file, String label) throws IOException {
        return readFileIfRegular(file, label, true);
    }

    private static byte[] readOptionalFile(Path file, String label) throws IOException {
        return readFileIfRegular(file, label, false);
    }

    private static byte[] readFileIfRegular(Path file, String label, boolean required) throws IOException {
        Path absolute = file.toAbsolutePath().normalize();
        if (!Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)) {
            if (required) {
                throw new IOException(label + " file does not exist: " + absolute);
            }
            return null;
        }
        if (!Files.isRegularFile(absolute, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException(label + " path is not a regular, non-symlink file: " + absolute);
        }
        long size = Files.size(absolute);
        if (size <= 0L) {
            throw new IOException(label + " file is empty: " + absolute);
        }
        if (size > MAX_FILE_BYTES) {
            throw new IOException(label + " file is " + size + " bytes, over the " + MAX_FILE_BYTES
                    + "-byte limit: " + absolute);
        }
        byte[] data = Files.readAllBytes(absolute);
        if (data.length == 0 || data.length > MAX_FILE_BYTES) {
            throw new IOException(label + " file changed while it was being read: " + absolute);
        }
        return data;
    }

    private static void restorePresent(Path target, byte[] data, String label) throws IOException {
        Path absolute = target.toAbsolutePath().normalize();
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException(label + " file has no parent directory: " + absolute);
        }
        Files.createDirectories(parent);
        if (Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(absolute, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException(label + " target is not a regular, non-symlink file: " + absolute);
        }
        if (contentEquals(absolute, data)) {
            return;
        }
        Path temporary = Files.createTempFile(parent, ".loom-player-snapshot-", ".tmp");
        boolean moved = false;
        try {
            try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(data);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            try {
                Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException exception) {
                Files.move(temporary, absolute, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;
        } finally {
            if (!moved) {
                Files.deleteIfExists(temporary);
            }
        }
        if (!contentEquals(absolute, data)) {
            throw new IOException(label + " file does not match the snapshot after restore: " + absolute);
        }
    }

    private static void deleteAbsent(Path target, String label) throws IOException {
        Path absolute = target.toAbsolutePath().normalize();
        if (Files.deleteIfExists(absolute) && Files.exists(absolute, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("could not remove the stale " + label + " file " + absolute);
        }
    }

    private static void deleteOldPlayerData(Path playerDataFile) throws IOException {
        Path absolute = playerDataFile.toAbsolutePath().normalize();
        Path old = absolute.resolveSibling(absolute.getFileName() + "_old");
        if (Files.deleteIfExists(old) && Files.exists(old, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("could not remove the old player-data fallback file " + old);
        }
    }

    private static boolean contentEquals(Path file, byte[] data) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }
        if (Files.size(file) != data.length) {
            return false;
        }
        return Arrays.equals(Files.readAllBytes(file), data);
    }

    @FunctionalInterface
    private interface RestoreStep {
        void run() throws IOException;
    }

    private static void attempt(List<IOException> failures, RestoreStep step) {
        try {
            step.run();
        } catch (IOException exception) {
            failures.add(exception);
        }
    }
}
