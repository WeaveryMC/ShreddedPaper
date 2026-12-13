package io.multipaper.shreddedpaper.loom;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.StringTag;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Read-only post-save audit for a real player's stats, playerdata, and one exact persisted block.
 *
 * <p>Region data is expected to be durable as soon as the save flush is acknowledged, so the target
 * chunk and block are read exactly once. Player stats and playerdata are written asynchronously by
 * the server, so only those two files are polled for a bounded amount of time.</p>
 */
public final class LoomGameplayDiskAudit {
    static final long PLAYER_FILE_POLL_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(45L);
    static final long PLAYER_FILE_POLL_INTERVAL_MILLIS = 250L;
    static final long MAX_STATS_BYTES = 16L * 1024L * 1024L;
    static final long MAX_PLAYER_DATA_BYTES = 64L * 1024L * 1024L;
    static final int SECTION_BLOCK_COUNT = 16 * 16 * 16;
    private static final String GOLD_BLOCK = "minecraft:gold_block";

    private LoomGameplayDiskAudit() {
    }

    public static void main(String[] args) {
        String identifier = "<unknown>";
        try {
            Options options = Options.parse(args);
            identifier = options.uuid().toString();
            long playTime = run(options);
            System.out.println(successLine(options.uuid(), playTime));
            System.out.flush();
        } catch (Throwable throwable) {
            System.err.println("LOOM_GAMEPLAY_DISK_ERROR uuid=" + identifier
                    + " message=" + diagnostic(throwable));
            throwable.printStackTrace(System.err);
            System.exit(1);
        }
    }

    static long run(Options options) throws IOException, InterruptedException {
        Path world = options.serverDir().resolve(options.worldName());
        Path regionDirectory = regionDirectory(world);

        // The Region file and its exact block must already be durable. Never retry this read:
        // retrying would hide a failed Moonrise save behind a later successful flush.
        CompoundTag chunk = LoomPersistedRegionReader.read(
                regionDirectory, options.chunkX(), options.chunkZ());
        if (chunk == null) {
            throw new IOException("missing persisted target chunk " + options.chunkX() + ","
                    + options.chunkZ() + " in " + regionDirectory);
        }
        String block = readBlockName(chunk, options.blockX(), options.blockY(), options.blockZ());
        if (!GOLD_BLOCK.equals(block)) {
            throw new IOException("target block " + options.blockX() + "," + options.blockY() + ","
                    + options.blockZ() + " is " + block + ", expected " + GOLD_BLOCK);
        }

        Path statsPath = world.resolve("players").resolve("stats").resolve(options.uuid() + ".json");
        Path playerDataPath = world.resolve("players").resolve("data").resolve(options.uuid() + ".dat");
        long deadline = System.nanoTime() + PLAYER_FILE_POLL_TIMEOUT_NANOS;
        String statsDifference = "not read";
        String playerDataDifference = "not read";
        long playTime = -1L;
        while (true) {
            try {
                playTime = readPlayTime(statsPath, options.minPlayTime());
                statsDifference = null;
            } catch (IOException | RuntimeException exception) {
                statsDifference = diagnostic(exception);
            }

            try {
                CompoundTag playerData = readPlayerData(playerDataPath);
                validatePlayerData(playerData, options.chunkX(), options.chunkZ());
                playerDataDifference = null;
            } catch (IOException | RuntimeException exception) {
                playerDataDifference = diagnostic(exception);
            }

            if (statsDifference == null && playerDataDifference == null) {
                return playTime;
            }

            if (System.nanoTime() >= deadline) {
                throw new IOException("timed out after "
                        + TimeUnit.NANOSECONDS.toSeconds(PLAYER_FILE_POLL_TIMEOUT_NANOS)
                        + "s waiting for asynchronous player saves; stats="
                        + (statsDifference == null ? "ok" : statsDifference)
                        + "; playerdata=" + (playerDataDifference == null ? "ok" : playerDataDifference));
            }
            Thread.sleep(PLAYER_FILE_POLL_INTERVAL_MILLIS);
        }
    }

    static Path regionDirectory(Path world) {
        Path dimensionScoped = world.resolve("dimensions").resolve("minecraft")
                .resolve("overworld").resolve("region");
        return Files.isDirectory(dimensionScoped) ? dimensionScoped : world.resolve("region");
    }

    static long readPlayTime(Path path, long minimum) throws IOException {
        if (minimum < 0L) {
            throw new IOException("minimum play_time must not be negative: " + minimum);
        }
        final long size;
        try {
            size = Files.size(path);
        } catch (NoSuchFileException exception) {
            throw new IOException("stats file does not exist: " + path, exception);
        }
        if (size <= 0L || size > MAX_STATS_BYTES) {
            throw new IOException("stats file has an invalid size " + size + ": " + path);
        }
        final String json;
        try {
            json = Files.readString(path, StandardCharsets.UTF_8);
        } catch (NoSuchFileException exception) {
            throw new IOException("stats file does not exist: " + path, exception);
        }
        return parsePlayTime(json, minimum);
    }

    static long parsePlayTime(String json, long minimum) throws IOException {
        if (minimum < 0L) {
            throw new IOException("minimum play_time must not be negative: " + minimum);
        }
        final JsonObject root;
        try {
            JsonElement parsed = JsonParser.parseString(json);
            if (!parsed.isJsonObject()) {
                throw new IOException("stats root is not a JSON object");
            }
            root = parsed.getAsJsonObject();
        } catch (RuntimeException exception) {
            throw new IOException("malformed stats JSON", exception);
        }

        JsonObject stats = objectMember(root, "stats", "stats");
        JsonObject custom = objectMember(stats, "minecraft:custom", "stats.minecraft:custom");
        JsonElement value = custom.get("minecraft:play_time");
        if (!(value instanceof JsonPrimitive primitive) || !primitive.isNumber()) {
            throw new IOException(
                    "stats.minecraft:custom.minecraft:play_time is missing or not numeric");
        }
        final long playTime;
        try {
            playTime = new BigDecimal(primitive.getAsString()).longValueExact();
        } catch (ArithmeticException | NumberFormatException exception) {
            throw new IOException("play_time is not an integer in the signed 64-bit range: "
                    + primitive, exception);
        }
        if (playTime < minimum) {
            throw new IOException("play_time=" + playTime + " is below required minimum " + minimum);
        }
        return playTime;
    }

    private static JsonObject objectMember(JsonObject parent, String name, String path)
            throws IOException {
        JsonElement value = parent.get(name);
        if (!(value instanceof JsonObject object)) {
            throw new IOException(path + " is missing or not a JSON object");
        }
        return object;
    }

    static CompoundTag readPlayerData(Path path) throws IOException {
        final long size;
        try {
            size = Files.size(path);
        } catch (NoSuchFileException exception) {
            throw new IOException("playerdata file does not exist: " + path, exception);
        }
        if (size <= 0L || size > MAX_PLAYER_DATA_BYTES) {
            throw new IOException("playerdata file has an invalid size " + size + ": " + path);
        }
        return NbtIo.readCompressed(path, NbtAccounter.create(MAX_PLAYER_DATA_BYTES));
    }

    static void validatePlayerData(CompoundTag data, int chunkX, int chunkZ) throws IOException {
        CompoundTag bukkit = data.getCompound("bukkit")
                .orElseThrow(() -> new IOException("playerdata bukkit tag is missing"));
        String lastKnownName = bukkit.getString("lastKnownName")
                .orElseThrow(() -> new IOException("playerdata bukkit.lastKnownName is missing"));
        if (lastKnownName.isBlank()) {
            throw new IOException("playerdata bukkit.lastKnownName is empty");
        }

        ListTag positions = data.getList("Pos")
                .orElseThrow(() -> new IOException("playerdata Pos is missing"));
        if (positions.size() != 3) {
            throw new IOException("playerdata Pos has " + positions.size()
                    + " entries, expected 3");
        }
        double x = positionEntry(positions, 0);
        double y = positionEntry(positions, 1);
        double z = positionEntry(positions, 2);
        if (!Double.isFinite(y)) {
            throw new IOException("playerdata Pos y is not finite");
        }
        int playerBlockX = floorToInt(x, "x");
        int playerBlockZ = floorToInt(z, "z");
        // Loom Regions are 8x8 chunks (the production default) and are the ownership unit this
        // acceptance run is proving. A player can move within that Region without crossing it.
        int expectedRegionX = chunkX >> 3;
        int expectedRegionZ = chunkZ >> 3;
        int playerRegionX = playerBlockX >> 7;
        int playerRegionZ = playerBlockZ >> 7;
        if (playerRegionX != expectedRegionX || playerRegionZ != expectedRegionZ) {
            throw new IOException("playerdata Pos Loom Region is " + playerRegionX + ","
                    + playerRegionZ + ", expected " + expectedRegionX + "," + expectedRegionZ
                    + " for chunk " + chunkX + "," + chunkZ);
        }

        ListTag inventory = data.getList("Inventory")
                .orElseThrow(() -> new IOException("playerdata Inventory is missing"));
        boolean hasGoldBlock = false;
        for (int index = 0; index < inventory.size(); index++) {
            final int entryIndex = index;
            CompoundTag entry = inventory.getCompound(index)
                    .orElseThrow(() -> new IOException("playerdata Inventory entry " + entryIndex
                            + " is not a compound"));
            String id = entry.getString("id")
                    .orElseThrow(() -> new IOException("playerdata Inventory entry " + entryIndex
                            + " has no id"));
            if (id.isBlank()) {
                throw new IOException("playerdata Inventory entry " + entryIndex
                        + " has an empty id");
            }
            int count = 1;
            if (entry.contains("count")) {
                count = entry.getInt("count")
                        .orElseThrow(() -> new IOException("playerdata Inventory entry " + entryIndex
                                + " has a non-integer count"));
                if (count <= 0) {
                    throw new IOException("playerdata Inventory entry " + entryIndex
                            + " has a non-positive count " + count);
                }
            }
            if (GOLD_BLOCK.equals(id)) {
                hasGoldBlock = true;
            }
        }
        if (!hasGoldBlock) {
            throw new IOException("playerdata Inventory does not contain " + GOLD_BLOCK);
        }
    }

    private static double positionEntry(ListTag positions, int index) throws IOException {
        return positions.getDouble(index)
                .orElseThrow(() -> new IOException("playerdata Pos entry " + index
                        + " is not a number"));
    }

    private static int floorToInt(double value, String axis) throws IOException {
        if (!Double.isFinite(value)) {
            throw new IOException("playerdata Pos " + axis + " is not finite");
        }
        double floored = Math.floor(value);
        if (floored < Integer.MIN_VALUE || floored > Integer.MAX_VALUE) {
            throw new IOException("playerdata Pos " + axis + " is outside the integer range");
        }
        return (int) floored;
    }

    /**
     * Decodes the current 26.3 Anvil {@code block_states} container without constructing a
     * LevelChunk or touching RegionFile/Moonrise I/O. The palette is authoritative; searching the
     * raw NBT for a block name would accept stale palette entries that no longer back the target.
     */
    static String readBlockName(CompoundTag chunk, int blockX, int blockY, int blockZ)
            throws IOException {
        int sectionY = Math.floorDiv(blockY, 16);
        if (sectionY < Byte.MIN_VALUE || sectionY > Byte.MAX_VALUE) {
            throw new IOException("target block Y=" + blockY
                    + " is outside the Anvil section Y byte range");
        }

        ListTag sections = chunk.getList("sections")
                .orElseThrow(() -> new IOException("chunk sections are missing"));
        CompoundTag selected = null;
        for (int index = 0; index < sections.size(); index++) {
            final int sectionIndex = index;
            CompoundTag section = sections.getCompound(index)
                    .orElseThrow(() -> new IOException("chunk section " + sectionIndex
                            + " is not a compound"));
            int storedY = section.getByte("Y")
                    .map(Byte::intValue)
                    .orElseThrow(() -> new IOException("chunk section " + sectionIndex
                            + " has no Y"));
            if (storedY == sectionY) {
                if (selected != null) {
                    throw new IOException("duplicate chunk section Y=" + sectionY);
                }
                selected = section;
            }
        }
        if (selected == null) {
            throw new IOException("chunk section Y=" + sectionY + " is missing");
        }

        CompoundTag blockStates = selected.getCompound("block_states")
                .orElseThrow(() -> new IOException("block_states is missing from section Y="
                        + sectionY));
        ListTag palette = blockStates.getList("palette")
                .orElseThrow(() -> new IOException("block_states palette is missing"));
        if (palette.isEmpty()) {
            throw new IOException("block_states palette is empty");
        }
        String[] names = new String[palette.size()];
        for (int index = 0; index < names.length; index++) {
            final int entryIndex = index;
            String name;
            if (palette.get(index) instanceof StringTag stringEntry) {
                // Default BlockStates use only their namespaced block ID in 26.3.
                name = stringEntry.value();
            } else if (palette.get(index) instanceof CompoundTag compoundEntry) {
                name = compoundEntry.getString("Name")
                        .orElseThrow(() -> new IOException("block_states palette entry " + entryIndex
                                + " has no Name"));
            } else {
                throw new IOException("block_states palette entry " + entryIndex
                        + " is neither a default-state string nor a compound");
            }
            if (name.isBlank()) {
                throw new IOException("block_states palette entry " + entryIndex
                        + " has an empty Name");
            }
            names[index] = name;
        }

        int localX = blockX & 15;
        int localY = blockY & 15;
        int localZ = blockZ & 15;
        int blockIndex = (localY << 8) | (localZ << 4) | localX;
        final int paletteIndex;
        if (names.length == 1) {
            if (blockStates.contains("data")) {
                long[] data = blockStates.getLongArray("data")
                        .orElseThrow(() -> new IOException(
                                "single-entry block_states data is not a long array"));
                if (data.length != 0) {
                    throw new IOException(
                            "single-entry block_states palette unexpectedly has packed data");
                }
            }
            paletteIndex = 0;
        } else {
            int bits = Math.max(4, 32 - Integer.numberOfLeadingZeros(names.length - 1));
            if (bits > 32) {
                throw new IOException("unsupported block_states palette width " + bits);
            }
            long[] data = blockStates.getLongArray("data")
                    .orElseThrow(() -> new IOException("packed block_states data is missing"));
            int valuesPerLong = 64 / bits;
            int expectedLongs = (SECTION_BLOCK_COUNT + valuesPerLong - 1) / valuesPerLong;
            if (data.length != expectedLongs) {
                throw new IOException("packed block_states data has " + data.length
                        + " longs, expected " + expectedLongs);
            }
            // SimpleBitStorage never splits a value across two longs.
            int cell = blockIndex / valuesPerLong;
            int shift = (blockIndex % valuesPerLong) * bits;
            long mask = (1L << bits) - 1L;
            paletteIndex = (int) ((data[cell] >>> shift) & mask);
            if (paletteIndex < 0 || paletteIndex >= names.length) {
                throw new IOException("block_states palette index " + paletteIndex
                        + " is outside palette size " + names.length);
            }
        }
        return names[paletteIndex];
    }

    static String successLine(UUID uuid, long playTime) {
        return "LOOM_GAMEPLAY_DISK_OK uuid=" + uuid + " play_time=" + playTime
                + " block=" + GOLD_BLOCK;
    }

    private static String diagnostic(Throwable throwable) {
        String message = throwable.getMessage();
        return throwable.getClass().getSimpleName()
                + (message == null ? "" : ": " + message.replace('\n', ' ').replace('\r', ' '));
    }

    record Options(Path serverDir, String worldName, UUID uuid, int chunkX, int chunkZ,
                   int blockX, int blockY, int blockZ, long minPlayTime) {
        static Options parse(String[] args) {
            if (args.length != 9) {
                throw new IllegalArgumentException(
                        "usage: serverDir worldName uuid chunkX chunkZ blockX blockY blockZ minPlayTime");
            }
            final Path serverDir;
            try {
                serverDir = Path.of(args[0]).toAbsolutePath().normalize();
            } catch (RuntimeException exception) {
                throw new IllegalArgumentException("invalid server directory: " + args[0], exception);
            }
            String worldName = args[1];
            if (worldName.isEmpty() || worldName.equals(".") || worldName.equals("..")
                    || worldName.indexOf('/') >= 0 || worldName.indexOf('\\') >= 0) {
                throw new IllegalArgumentException("invalid world name: " + worldName);
            }
            final UUID uuid;
            try {
                uuid = UUID.fromString(args[2]);
            } catch (RuntimeException exception) {
                throw new IllegalArgumentException("invalid player UUID: " + args[2], exception);
            }
            int chunkX = Integer.parseInt(args[3]);
            int chunkZ = Integer.parseInt(args[4]);
            int blockX = Integer.parseInt(args[5]);
            int blockY = Integer.parseInt(args[6]);
            int blockZ = Integer.parseInt(args[7]);
            long minPlayTime = Long.parseLong(args[8]);
            if (minPlayTime < 0L) {
                throw new IllegalArgumentException("minPlayTime must not be negative");
            }
            if (blockX >> 4 != chunkX || blockZ >> 4 != chunkZ) {
                throw new IllegalArgumentException(
                        "block X/Z " + blockX + "," + blockZ + " is not inside chunk "
                                + chunkX + "," + chunkZ);
            }
            int sectionY = Math.floorDiv(blockY, 16);
            if (sectionY < Byte.MIN_VALUE || sectionY > Byte.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "block Y=" + blockY + " is outside the Anvil section Y byte range");
            }
            return new Options(serverDir, worldName, uuid, chunkX, chunkZ,
                    blockX, blockY, blockZ, minPlayTime);
        }
    }
}
