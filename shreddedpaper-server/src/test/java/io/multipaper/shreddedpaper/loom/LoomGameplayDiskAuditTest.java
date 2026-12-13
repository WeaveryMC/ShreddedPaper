package io.multipaper.shreddedpaper.loom;

import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.DoubleTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.StringTag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomGameplayDiskAuditTest {
    private static final String GOLD_BLOCK = "minecraft:gold_block";
    private static final String STONE = "minecraft:stone";
    private static final int CHUNK_X = 2;
    private static final int CHUNK_Z = 3;
    private static final int BASE_X = CHUNK_X * 16;
    private static final int BASE_Z = CHUNK_Z * 16;

    @Test
    void readsSingleEntryPaletteWithoutPackedData() throws Exception {
        CompoundTag chunk = chunk(section(0, palette(GOLD_BLOCK), null));

        assertEquals(GOLD_BLOCK, LoomGameplayDiskAudit.readBlockName(
                chunk, BASE_X + 5, 5, BASE_Z + 6));
    }

    @Test
    void readsDefaultBlockStatesFromStringPaletteEntries() throws Exception {
        CompoundTag single = chunk(section(0, stringPalette(GOLD_BLOCK), null));
        assertEquals(GOLD_BLOCK, LoomGameplayDiskAudit.readBlockName(
                single, BASE_X + 5, 5, BASE_Z + 6));

        ListTag palette = stringPalette("minecraft:air", GOLD_BLOCK);
        long[] data = new long[256];
        data[0] = 1L; // The first cell selects gold; all other cells select air.
        CompoundTag packed = chunk(section(0, palette, data));
        assertEquals(GOLD_BLOCK, LoomGameplayDiskAudit.readBlockName(
                packed, BASE_X, 0, BASE_Z));
        assertEquals("minecraft:air", LoomGameplayDiskAudit.readBlockName(
                packed, BASE_X + 1, 0, BASE_Z));
    }

    @Test
    void acceptsAnEmptyPackedDataArrayForASingleEntryPalette() throws Exception {
        CompoundTag chunk = chunk(section(0, palette(GOLD_BLOCK), new long[0]));

        assertEquals(GOLD_BLOCK, LoomGameplayDiskAudit.readBlockName(
                chunk, BASE_X, 0, BASE_Z));
    }

    @Test
    void rejectsPackedDataForASingleEntryPalette() {
        CompoundTag chunk = chunk(section(0, palette(GOLD_BLOCK), new long[]{0L}));

        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(chunk, BASE_X, 0, BASE_Z));
        assertTrue(exception.getMessage().contains("unexpectedly has packed data"));
    }

    @Test
    void ignoresPaletteEntriesThatDoNotBackTheTargetIndex() throws Exception {
        long[] data = new long[256];
        CompoundTag chunk = chunk(section(0, palette(STONE, GOLD_BLOCK), data));

        // The palette still contains the old gold entry, but every cell points at stone.
        assertEquals(STONE, LoomGameplayDiskAudit.readBlockName(
                chunk, BASE_X + 7, 4, BASE_Z + 9));
    }

    @Test
    void decodesPackedValuesAtALongBoundaryWithoutSplittingThem() throws Exception {
        ListTag palette = paletteOfSize17();
        long[] data = new long[(4096 + 11) / 12];
        data[0] = 15L << 55; // Block index 11, the last value in the first long.
        data[1] = 16L;       // Block index 12, the first value in the second long.
        CompoundTag chunk = chunk(section(0, palette, data));

        assertEquals(STONE, LoomGameplayDiskAudit.readBlockName(
                chunk, BASE_X + 11, 0, BASE_Z));
        assertEquals(GOLD_BLOCK, LoomGameplayDiskAudit.readBlockName(
                chunk, BASE_X + 12, 0, BASE_Z));
    }

    @Test
    void rejectsMissingPackedData() {
        CompoundTag chunk = chunk(section(0, palette(STONE, GOLD_BLOCK), null));

        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(chunk, BASE_X, 0, BASE_Z));
        assertTrue(exception.getMessage().contains("packed block_states data is missing"));
    }

    @Test
    void rejectsPackedDataWithTheWrongLength() {
        CompoundTag chunk = chunk(section(0, palette(STONE, GOLD_BLOCK), new long[255]));

        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(chunk, BASE_X, 0, BASE_Z));
        assertTrue(exception.getMessage().contains("expected 256"));
    }

    @Test
    void rejectsAnOutOfRangePaletteIndex() {
        long[] data = new long[256];
        data[6] = 2L << 16; // Block index 100 selects a third entry that does not exist.
        CompoundTag chunk = chunk(section(0, palette(STONE, GOLD_BLOCK), data));

        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(chunk, BASE_X + 4, 0, BASE_Z + 6));
        assertTrue(exception.getMessage().contains("outside palette size"));
    }

    @Test
    void rejectsMissingDuplicateAndMalformedSections() {
        CompoundTag missing = chunk(section(1, palette(GOLD_BLOCK), null));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(missing, BASE_X, 0, BASE_Z));

        ListTag duplicateSections = new ListTag();
        duplicateSections.add(section(0, palette(GOLD_BLOCK), null));
        duplicateSections.add(section(0, palette(GOLD_BLOCK), null));
        CompoundTag duplicate = new CompoundTag();
        duplicate.put("sections", duplicateSections);
        IOException duplicateException = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(duplicate, BASE_X, 0, BASE_Z));
        assertTrue(duplicateException.getMessage().contains("duplicate chunk section"));

        ListTag malformedSections = new ListTag();
        malformedSections.add(StringTag.valueOf("not a section"));
        CompoundTag malformed = new CompoundTag();
        malformed.put("sections", malformedSections);
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(malformed, BASE_X, 0, BASE_Z));
    }

    @Test
    void rejectsMalformedPaletteAndBlockStates() {
        ListTag namelessPalette = new ListTag();
        namelessPalette.add(new CompoundTag());
        CompoundTag malformedPalette = chunk(section(0, namelessPalette, null));
        IOException paletteException = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(malformedPalette, BASE_X, 0, BASE_Z));
        assertTrue(paletteException.getMessage().contains("has no Name"));

        CompoundTag section = new CompoundTag();
        section.putByte("Y", (byte) 0);
        CompoundTag missingPalette = chunk(section);
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.readBlockName(missingPalette, BASE_X, 0, BASE_Z));
    }

    @Test
    void parsesAndEnforcesMinimumPlayTime() throws Exception {
        String json = "{\"stats\":{\"minecraft:custom\":{\"minecraft:play_time\":1234}}}";
        assertEquals(1234L, LoomGameplayDiskAudit.parsePlayTime(json, 1200L));

        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime(json, 1235L));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime(
                        "{\"stats\":{\"minecraft:custom\":{\"minecraft:play_time\":12.5}}}", 0L));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime(
                        "{\"stats\":{\"minecraft:custom\":{\"minecraft:play_time\":\"1234\"}}}", 0L));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime(
                        "{\"stats\":{\"minecraft:custom\":{}}}", 0L));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime("not json", 0L));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.parsePlayTime("[]", 0L));
    }

    @Test
    void prefersTheDimensionScopedRegionLayout(@TempDir Path world) throws Exception {
        Path scoped = world.resolve("dimensions").resolve("minecraft")
                .resolve("overworld").resolve("region");
        Files.createDirectories(scoped);

        assertEquals(scoped, LoomGameplayDiskAudit.regionDirectory(world));
        Path legacyWorld = world.resolve("legacy");
        assertEquals(legacyWorld.resolve("region"),
                LoomGameplayDiskAudit.regionDirectory(legacyWorld));
    }

    @Test
    void auditsACompleteSyntheticServerDirectory(@TempDir Path serverDir) throws Exception {
        UUID uuid = UUID.randomUUID();
        Path world = serverDir.resolve("world");
        CompoundTag chunk = chunk(section(0, palette(GOLD_BLOCK), null));
        chunk.putInt("xPos", 0);
        chunk.putInt("zPos", 0);
        writeRegion(world.resolve("region"), 0, 0, chunk);

        Path stats = world.resolve("players").resolve("stats").resolve(uuid + ".json");
        Files.createDirectories(stats.getParent());
        Files.writeString(stats,
                "{\"stats\":{\"minecraft:custom\":{\"minecraft:play_time\":50}}}");

        Path playerData = world.resolve("players").resolve("data").resolve(uuid + ".dat");
        Files.createDirectories(playerData.getParent());
        NbtIo.writeCompressed(playerData("LoomGameplayA", 5.5, 100.0, 6.5,
                inventory(GOLD_BLOCK)), playerData);

        LoomGameplayDiskAudit.Options options = LoomGameplayDiskAudit.Options.parse(
                new String[]{serverDir.toString(), "world", uuid.toString(),
                        "0", "0", "5", "4", "6", "40"});
        assertEquals(50L, LoomGameplayDiskAudit.run(options));
    }

    @Test
    void emitsTheRequiredSuccessLine() {
        UUID uuid = UUID.fromString("11111111-2222-3333-4444-555555555555");
        assertEquals("LOOM_GAMEPLAY_DISK_OK uuid=" + uuid
                        + " play_time=50 block=minecraft:gold_block",
                LoomGameplayDiskAudit.successLine(uuid, 50L));
    }

    @Test
    void readsCompressedPlayerDataWithTheCurrentApi(@TempDir Path directory) throws Exception {
        Path file = directory.resolve(UUID.randomUUID() + ".dat");
        NbtIo.writeCompressed(playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventory(GOLD_BLOCK)), file);

        CompoundTag data = LoomGameplayDiskAudit.readPlayerData(file);
        assertDoesNotThrow(() -> LoomGameplayDiskAudit.validatePlayerData(data, 800, 800));
    }

    @Test
    void rejectsNonNbtPlayerData(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("broken.dat");
        Files.writeString(file, "not compressed nbt");

        assertThrows(IOException.class, () -> LoomGameplayDiskAudit.readPlayerData(file));
    }

    @Test
    void requiresBukkitLastKnownName() {
        CompoundTag data = playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventory(GOLD_BLOCK));
        data.remove("bukkit");
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(data, 800, 800));

        CompoundTag blankName = playerData(" ", 12804.5, 101.0, 12804.5,
                inventory(GOLD_BLOCK));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(blankName, 800, 800));
    }

    @Test
    void acceptsAnotherChunkInsideTheTargetLoomRegion() {
        // Chunk 807 is a different chunk but the same 8x8 Loom Region as chunk 800.
        CompoundTag sameLoomRegion = playerData("LoomGameplayA", 807 * 16 + 0.5, 101.0,
                12804.5, inventory(GOLD_BLOCK));

        assertDoesNotThrow(
                () -> LoomGameplayDiskAudit.validatePlayerData(sameLoomRegion, 800, 800));
    }

    @Test
    void rejectsPlayerPosOutsideTheTargetLoomRegion() {
        CompoundTag outside = playerData("LoomGameplayA", 0.5, 101.0, 0.5,
                inventory(GOLD_BLOCK));
        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(outside, 800, 800));
        assertTrue(exception.getMessage().contains("Pos Loom Region"));

        // Chunk 808 is still inside Anvil region r.25.25, but it belongs to Loom Region 101,100.
        CompoundTag anotherLoomRegion = playerData("LoomGameplayA", 808 * 16 + 0.5, 101.0,
                12804.5, inventory(GOLD_BLOCK));
        IOException loomRegionException = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(anotherLoomRegion, 800, 800));
        assertTrue(loomRegionException.getMessage().contains("expected 100,100"));

        CompoundTag notFinite = playerData("LoomGameplayA", Double.NaN, 101.0, 12804.5,
                inventory(GOLD_BLOCK));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(notFinite, 800, 800));

        CompoundTag shortPos = playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventory(GOLD_BLOCK));
        ListTag positions = new ListTag();
        positions.add(DoubleTag.valueOf(12804.5));
        shortPos.put("Pos", positions);
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(shortPos, 800, 800));
    }

    @Test
    void requiresAPositiveGoldBlockStackInInventory() {
        CompoundTag missing = playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventory(STONE));
        IOException exception = assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(missing, 800, 800));
        assertTrue(exception.getMessage().contains("does not contain"));

        CompoundTag zeroCount = playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventoryWithCount(GOLD_BLOCK, 0));
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(zeroCount, 800, 800));

        CompoundTag malformed = playerData("LoomGameplayA", 12804.5, 101.0, 12804.5,
                inventory(GOLD_BLOCK));
        ListTag entries = new ListTag();
        entries.add(StringTag.valueOf("not an item"));
        malformed.put("Inventory", entries);
        assertThrows(IOException.class,
                () -> LoomGameplayDiskAudit.validatePlayerData(malformed, 800, 800));
    }

    @Test
    void rejectsInvalidCliCoordinates() {
        assertThrows(IllegalArgumentException.class, () -> LoomGameplayDiskAudit.Options.parse(
                new String[]{"server", "world", UUID.randomUUID().toString(),
                        "2", "3", "48", "0", "48", "1"}));
        assertThrows(IllegalArgumentException.class, () -> LoomGameplayDiskAudit.Options.parse(
                new String[]{"server", "../world", UUID.randomUUID().toString(),
                        "2", "3", "32", "0", "48", "1"}));
        assertThrows(IllegalArgumentException.class, () -> LoomGameplayDiskAudit.Options.parse(
                new String[]{"server", "world", UUID.randomUUID().toString(),
                        "2", "3", "32", "0", "48", "-1"}));
    }

    private static CompoundTag chunk(CompoundTag section) {
        ListTag sections = new ListTag();
        sections.add(section);
        CompoundTag chunk = new CompoundTag();
        chunk.put("sections", sections);
        return chunk;
    }

    private static CompoundTag section(int y, ListTag palette, long[] data) {
        CompoundTag blockStates = new CompoundTag();
        blockStates.put("palette", palette);
        if (data != null) {
            blockStates.putLongArray("data", data);
        }
        CompoundTag section = new CompoundTag();
        section.putByte("Y", (byte) y);
        section.put("block_states", blockStates);
        return section;
    }

    private static ListTag stringPalette(String... names) {
        ListTag palette = new ListTag();
        for (String name : names) {
            palette.add(StringTag.valueOf(name));
        }
        return palette;
    }

    private static ListTag palette(String... names) {
        ListTag palette = new ListTag();
        for (String name : names) {
            CompoundTag entry = new CompoundTag();
            entry.putString("Name", name);
            palette.add(entry);
        }
        return palette;
    }

    private static ListTag paletteOfSize17() {
        ListTag palette = new ListTag();
        for (int index = 0; index < 16; index++) {
            CompoundTag entry = new CompoundTag();
            entry.putString("Name", STONE);
            palette.add(entry);
        }
        CompoundTag gold = new CompoundTag();
        gold.putString("Name", GOLD_BLOCK);
        palette.add(gold);
        return palette;
    }

    private static void writeRegion(Path directory, int chunkX, int chunkZ, CompoundTag chunk)
            throws IOException {
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(encoded)) {
            NbtIo.write(chunk, output);
        }
        byte[] nbt = encoded.toByteArray();
        if (nbt.length + 5 > 4096) {
            throw new IOException("test chunk is too large for a single Anvil sector");
        }
        ByteBuffer region = ByteBuffer.allocate(4096 * 3).order(ByteOrder.BIG_ENDIAN);
        int index = (chunkX & 31) + (chunkZ & 31) * 32;
        region.putInt(index * 4, (2 << 8) | 1);
        region.putInt(8192, nbt.length + 1);
        region.put(8196, (byte) 3); // RegionFileVersion.VERSION_NONE
        region.position(8197);
        region.put(nbt);
        Files.createDirectories(directory);
        Files.write(directory.resolve("r." + (chunkX >> 5) + "." + (chunkZ >> 5) + ".mca"),
                region.array());
    }

    private static CompoundTag playerData(String lastKnownName, double x, double y, double z,
                                          ListTag inventory) {
        CompoundTag data = new CompoundTag();
        CompoundTag bukkit = new CompoundTag();
        bukkit.putString("lastKnownName", lastKnownName);
        data.put("bukkit", bukkit);
        ListTag positions = new ListTag();
        positions.add(DoubleTag.valueOf(x));
        positions.add(DoubleTag.valueOf(y));
        positions.add(DoubleTag.valueOf(z));
        data.put("Pos", positions);
        data.put("Inventory", inventory);
        return data;
    }

    private static ListTag inventory(String id) {
        ListTag entries = new ListTag();
        CompoundTag entry = new CompoundTag();
        entry.putString("id", id);
        entries.add(entry);
        return entries;
    }

    private static ListTag inventoryWithCount(String id, int count) {
        ListTag entries = new ListTag();
        CompoundTag entry = new CompoundTag();
        entry.putString("id", id);
        entry.putInt("count", count);
        entries.add(entry);
        return entries;
    }
}
