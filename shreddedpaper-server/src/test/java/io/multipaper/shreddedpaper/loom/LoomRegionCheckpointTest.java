package io.multipaper.shreddedpaper.loom;

import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtIo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LoomRegionCheckpointTest {
    @TempDir
    Path temporary;

    @Test
    void roundTripPreservesNestedDataAndChecksum() throws Exception {
        LoomRegionCheckpoint.Capture original = new LoomRegionCheckpoint.Capture(validRoot(), 1);
        LoomRegionCheckpoint.write(original, temporary);
        LoomRegionCheckpoint.Capture restored = LoomRegionCheckpoint.read(temporary.resolve("checkpoint.nbt"));
        assertEquals(original.data(), restored.data());
        assertEquals(original.epoch(), restored.epoch());
        assertEquals(original.world(), restored.world());
    }

    @Test
    void byteStreamRoundTripUsesTheSameValidation() throws Exception {
        LoomRegionCheckpoint.Capture original = new LoomRegionCheckpoint.Capture(validRoot(), 1);
        byte[] encoded = LoomRegionCheckpoint.encode(original);
        LoomRegionCheckpoint.Capture restored = LoomRegionCheckpoint.read(encoded);
        assertEquals(original.data(), restored.data());
        assertEquals(original.epoch(), restored.epoch());
        assertEquals(original.world(), restored.world());
    }

    @Test
    void modifiedPayloadFailsChecksumValidation() throws Exception {
        LoomRegionCheckpoint.Capture original = new LoomRegionCheckpoint.Capture(validRoot(), 1);
        LoomRegionCheckpoint.write(original, temporary);
        Path path = temporary.resolve("checkpoint.nbt");
        CompoundTag modified = NbtIo.readCompressed(path, net.minecraft.nbt.NbtAccounter.unlimitedHeap());
        modified.putLong("Epoch", original.epoch() + 1);
        NbtIo.writeCompressed(modified, path);
        assertThrows(IOException.class, () -> LoomRegionCheckpoint.read(path));
    }

    @Test
    void wrongChunkCoordinatesAreRejected() throws Exception {
        CompoundTag root = validRoot();
        CompoundTag entry = root.getCompound("Chunks").orElseThrow().getCompound("0").orElseThrow();
        entry.getCompound("Chunk").orElseThrow().putInt("xPos", 1);
        root.remove("Checksum");
        LoomRegionCheckpoint.Capture changed = new LoomRegionCheckpoint.Capture(root, 1);
        LoomRegionCheckpoint.write(changed, temporary);
        assertThrows(IOException.class, () -> LoomRegionCheckpoint.read(temporary.resolve("checkpoint.nbt")));
    }

    private static CompoundTag validRoot() {
        CompoundTag root = new CompoundTag();
        root.putInt("Format", 1);
        root.putString("World", "minecraft:overworld");
        root.putInt("RegionX", 0);
        root.putInt("RegionZ", 0);
        root.putInt("RegionShift", 0);
        root.putLong("Epoch", 7);
        root.putInt("ChunkCount", 1);
        CompoundTag chunkEntry = new CompoundTag();
        CompoundTag chunk = new CompoundTag();
        chunk.putInt("xPos", 0);
        chunk.putInt("zPos", 0);
        CompoundTag nested = new CompoundTag();
        ListTag list = new ListTag();
        list.add(net.minecraft.nbt.StringTag.valueOf("named-entity"));
        nested.put("Entities", list);
        chunk.put("BlockEntity", nested);
        chunkEntry.put("Chunk", chunk);
        CompoundTag chunks = new CompoundTag();
        chunks.put("0", chunkEntry);
        root.put("Chunks", chunks);
        return root;
    }
}
