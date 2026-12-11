package io.multipaper.shreddedpaper.loom;

import mc.weavery.loom.region.RegionId;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtIo;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.zip.DeflaterOutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LoomWorldStoreStartupRestoreTest {
    private static final UUID OPERATION = UUID.fromString("42a578ba-c074-4b4c-987c-31c463af8c14");
    private static final RegionId REGION = new RegionId("minecraft:overworld", -2, 7);

    @TempDir
    Path temporary;

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void startupLogRecordsAreCompleteAndStable() {
        LoomWorldStoreRegion.Version version = new LoomWorldStoreRegion.Version(
                9L, 7L, OPERATION, "node-a", 64, "ab".repeat(32));
        assertEquals("LOOM_WORLDSTORE_STARTUP_MISSING world=minecraft:overworld region=-2,7",
                LoomWorldStoreStartupRestore.missingLog(REGION));
        assertEquals("LOOM_WORLDSTORE_STARTUP_RESTORED epoch=8 writtenEpoch=7 sequence=9 chunks=64"
                        + " reused=false world=minecraft:overworld region=-2,7",
                LoomWorldStoreStartupRestore.restoredLog(REGION, 8L, version, false));
        assertEquals("LOOM_WORLDSTORE_STARTUP_RESTORED epoch=7 writtenEpoch=7 sequence=9 chunks=64"
                        + " reused=true world=minecraft:overworld region=-2,7",
                LoomWorldStoreStartupRestore.restoredLog(REGION, 7L, version, true));
    }

    @Test
    void materializationEpochAndDeadlineAreFailClosed() {
        assertEquals(8L, LoomWorldStoreStartupRestore.targetEpoch(7L));
        assertThrows(IllegalStateException.class, () -> LoomWorldStoreStartupRestore.targetEpoch(Long.MAX_VALUE));
        assertThrows(IllegalStateException.class,
                () -> LoomWorldStoreStartupRestore.requireRemaining(System.nanoTime() - 1L));
        assertDoesNotThrow(() -> LoomWorldStoreStartupRestore.requireRemaining(
                System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(1)));
    }

    @Test
    void persistedComparisonNormalizesOnlyTimeAndDerivedLight() {
        CompoundTag expected = entry();
        CompoundTag actual = expected.getCompound("Chunk").orElseThrow().copy();
        actual.putLong("LastUpdate", 999L);
        actual.putLong("InhabitedTime", 888L);
        CompoundTag section = (CompoundTag) actual.getListOrEmpty("sections").get(0);
        byte[] changedLight = new byte[2048];
        java.util.Arrays.fill(changedLight, (byte) 17);
        section.putByteArray("BlockLight", changedLight);

        assertDoesNotThrow(() -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected, actual,
                expected.getCompound("Entities").orElseThrow(), expected.getCompound("POI").orElseThrow()));
    }

    @Test
    void persistedComparisonRejectsBlockEntityEntityAndPoiChanges() {
        CompoundTag expected = entry();
        CompoundTag changedBlockEntity = expected.getCompound("Chunk").orElseThrow().copy();
        CompoundTag chest = (CompoundTag) changedBlockEntity.getListOrEmpty("block_entities").get(0);
        chest.putString("CustomName", "changed");
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                changedBlockEntity, expected.getCompound("Entities").orElseThrow(),
                expected.getCompound("POI").orElseThrow()));

        CompoundTag changedEntities = expected.getCompound("Entities").orElseThrow().copy();
        CompoundTag entity = (CompoundTag) changedEntities.getListOrEmpty("Entities").get(0);
        entity.putString("CustomName", "same-identity-different-data");
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), changedEntities,
                expected.getCompound("POI").orElseThrow()));

        CompoundTag changedPoi = expected.getCompound("POI").orElseThrow().copy();
        changedPoi.putString("changed", "value");
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), expected.getCompound("Entities").orElseThrow(),
                changedPoi));
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                null, expected.getCompound("Entities").orElseThrow(), expected.getCompound("POI").orElseThrow()));
    }

    @Test
    void persistedComparisonNormalizesOnlyWorldIdentityAndRuntimeAge() {
        CompoundTag expected = entry();
        CompoundTag expectedEntity = (CompoundTag) expected.getCompound("Entities").orElseThrow()
                .getListOrEmpty("Entities").get(0);
        ListTag expectedPassengers = new ListTag();
        CompoundTag expectedPassenger = new CompoundTag();
        expectedPassenger.putString("id", "minecraft:armor_stand");
        expectedPassengers.add(expectedPassenger);
        expectedEntity.put("Passengers", expectedPassengers);

        CompoundTag actualEntities = expected.getCompound("Entities").orElseThrow().copy();
        CompoundTag entity = (CompoundTag) actualEntities.getListOrEmpty("Entities").get(0);
        CompoundTag actualPassenger = (CompoundTag) entity.getListOrEmpty("Passengers").get(0);
        actualPassenger.putLong("WorldUUIDLeast", 43L);
        actualPassenger.putLong("WorldUUIDMost", 44L);
        actualPassenger.putInt("Spigot.ticksLived", 10000);
        entity.putLong("WorldUUIDLeast", 42L);
        entity.putLong("WorldUUIDMost", 43L);
        entity.putInt("Spigot.ticksLived", 9999);
        assertDoesNotThrow(() -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), actualEntities,
                expected.getCompound("POI").orElseThrow()));

        entity.putDouble("fall_distance", 2.0D);
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), actualEntities,
                expected.getCompound("POI").orElseThrow()));
    }

    @Test
    void persistedComparisonUsesAttributeIdsNotHashIterationOrder() {
        CompoundTag expected = entry();
        CompoundTag expectedEntity = (CompoundTag) expected.getCompound("Entities").orElseThrow()
                .getListOrEmpty("Entities").get(0);
        ListTag attributes = new ListTag();
        attributes.add(packedAttribute("minecraft:max_health", 20.0D));
        attributes.add(packedAttribute("minecraft:scale", 1.0D));
        expectedEntity.put("attributes", attributes);

        CompoundTag actualEntities = expected.getCompound("Entities").orElseThrow().copy();
        CompoundTag actualEntity = (CompoundTag) actualEntities.getListOrEmpty("Entities").get(0);
        ListTag reordered = new ListTag();
        reordered.add(packedAttribute("minecraft:scale", 1.0D));
        reordered.add(packedAttribute("minecraft:max_health", 20.0D));
        actualEntity.put("attributes", reordered);
        assertDoesNotThrow(() -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), actualEntities,
                expected.getCompound("POI").orElseThrow()));

        ((CompoundTag) reordered.get(1)).putDouble("base", 1.0D);
        assertThrows(IllegalStateException.class, () -> LoomRegionCheckpoint.verifyPersisted(0, 0, expected,
                expected.getCompound("Chunk").orElseThrow(), actualEntities,
                expected.getCompound("POI").orElseThrow()));
    }

    @Test
    void rawAnvilReaderReadsWithoutRecoveryWrites() throws Exception {
        CompoundTag chunk = chunk();
        Path region = writeChunk(chunk, 2);
        byte[] before = Files.readAllBytes(region);
        assertEquals(chunk, LoomPersistedRegionReader.read(temporary, 0, 0));
        assertArrayEquals(before, Files.readAllBytes(region));
    }

    @Test
    void rawAnvilReaderFailsClosedOnMissingNonregularAndMalformedData() throws Exception {
        assertNull(LoomPersistedRegionReader.read(temporary, 0, 0));
        Path region = temporary.resolve("r.0.0.mca");
        Files.createDirectory(region);
        assertThrows(IOException.class, () -> LoomPersistedRegionReader.read(temporary, 0, 0));
        Files.delete(region);

        Path malformed = writeChunk(chunk(), 1);
        byte[] before = Files.readAllBytes(malformed);
        assertThrows(IOException.class, () -> LoomPersistedRegionReader.read(temporary, 0, 0));
        assertArrayEquals(before, Files.readAllBytes(malformed));
    }

    @Test
    void rawAnvilReaderRejectsContradictoryCoordinates() throws Exception {
        CompoundTag wrong = chunk();
        wrong.putInt("xPos", 1);
        writeChunk(wrong, 2);
        assertThrows(IOException.class, () -> LoomPersistedRegionReader.read(temporary, 0, 0));
    }

    private Path writeChunk(CompoundTag chunk, int declaredSector) throws IOException {
        byte[] compressed;
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
            try (DataOutputStream output = new DataOutputStream(new DeflaterOutputStream(bytes))) {
                NbtIo.write(chunk, output);
            }
            compressed = bytes.toByteArray();
        }
        int sectors = (5 + compressed.length + 4095) / 4096;
        ByteBuffer anvil = ByteBuffer.allocate(8192 + sectors * 4096);
        anvil.putInt(0, declaredSector << 8 | sectors);
        anvil.position(8192);
        anvil.putInt(compressed.length + 1);
        anvil.put((byte) 2);
        anvil.put(compressed);
        Path path = temporary.resolve("r.0.0.mca");
        Files.write(path, anvil.array());
        return path;
    }

    private static CompoundTag packedAttribute(String id, double base) {
        CompoundTag attribute = new CompoundTag();
        attribute.putString("id", id);
        attribute.putDouble("base", base);
        return attribute;
    }

    private static CompoundTag entry() {
        CompoundTag entry = new CompoundTag();
        entry.put("Chunk", chunk());
        CompoundTag entities = new CompoundTag();
        ListTag entityList = new ListTag();
        CompoundTag entity = new CompoundTag();
        entity.putString("id", "minecraft:armor_stand");
        entity.putString("CustomName", "loom-checkpoint-before");
        entity.putIntArray("UUID", new int[]{1, 2, 3, 4});
        entityList.add(entity);
        entities.put("Entities", entityList);
        entry.put("Entities", entities);
        CompoundTag poi = new CompoundTag();
        poi.putString("Ticket", "loom");
        entry.put("POI", poi);
        return entry;
    }

    private static CompoundTag chunk() {
        CompoundTag chunk = new CompoundTag();
        chunk.putInt("xPos", 0);
        chunk.putInt("zPos", 0);
        chunk.putLong("LastUpdate", 10L);
        chunk.putLong("InhabitedTime", 20L);
        chunk.putString("Status", "full");
        ListTag sections = new ListTag();
        CompoundTag section = new CompoundTag();
        section.putByte("Y", (byte) 0);
        section.put("block_states", new CompoundTag());
        section.put("biomes", new CompoundTag());
        section.putByteArray("BlockLight", new byte[2048]);
        section.putByteArray("SkyLight", new byte[2048]);
        sections.add(section);
        chunk.put("sections", sections);
        ListTag blockEntities = new ListTag();
        CompoundTag chest = new CompoundTag();
        chest.putString("id", "minecraft:chest");
        chest.putInt("x", 1);
        chest.putInt("y", 64);
        chest.putInt("z", 1);
        blockEntities.add(chest);
        chunk.put("block_entities", blockEntities);
        return chunk;
    }
}
