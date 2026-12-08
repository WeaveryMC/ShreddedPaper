package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.Tag;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.LevelChunk;
import net.minecraft.world.level.chunk.storage.SerializableChunkData;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/** Explicit checkpoint probe for a fully loaded Region; never a live-world migration. */
public final class LoomRegionCheckpoint {
    private static final int FORMAT = 1;
    private static final long MAX_CHECKPOINT_BYTES = 256L * 1024L * 1024L;

    private LoomRegionCheckpoint() {
    }

    public static Capture capture(ServerLevel level, RegionPos region, long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        LoomWriteFence.require(level, region.getLowerChunkX(), region.getLowerChunkZ(), epoch);
        CompoundTag root = new CompoundTag();
        root.putInt("Format", FORMAT);
        root.putString("World", WorldUtil.getWorldName(level));
        root.putInt("RegionX", region.x);
        root.putInt("RegionZ", region.z);
        root.putInt("RegionShift", RegionPos.REGION_SHIFT);
        root.putLong("Epoch", epoch);
        CompoundTag chunks = new CompoundTag();
        int count = 0;
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                ChunkAccess chunk = level.getChunkSource().getChunkAtIfCachedImmediately(x, z);
                if (!(chunk instanceof LevelChunk) || !chunk.canBeSerialized()) {
                    throw new IllegalStateException("Region contains an unloaded or unserializable chunk " + x + "," + z);
                }
                NewChunkHolder holder = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler()
                        .chunkHolderManager.getChunkHolder(x, z);
                if (holder == null || holder.getEntityChunk() == null || holder.getPoiChunk() == null) {
                    throw new IllegalStateException("Region chunk has not loaded entity and POI data " + x + "," + z);
                }
                CompoundTag entry = new CompoundTag();
                entry.put("Chunk", SerializableChunkData.copyOf(level, chunk).write());
                CompoundTag entities = holder.getEntityChunk().save();
                if (entities != null) {
                    entry.put("Entities", entities);
                }
                CompoundTag poi = holder.getPoiChunk().save();
                if (poi != null) {
                    entry.put("POI", poi);
                }
                chunks.put(Long.toString(ChunkPos.pack(x, z)), entry);
                count++;
            }
        }
        LoomWriteFence.require(level, region.getLowerChunkX(), region.getLowerChunkZ(), epoch);
        root.put("Chunks", chunks);
        root.putInt("ChunkCount", count);
        return new Capture(root, count);
    }

    public static Path write(Capture capture, Path directory) throws IOException {
        Files.createDirectories(directory);
        Path target = directory.resolve("checkpoint.nbt");
        Path temporary = Files.createTempFile(directory, ".checkpoint-", ".tmp");
        boolean written = false;
        try {
            NbtIo.writeCompressed(capture.data(), temporary);
            try (var channel = java.nio.channels.FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            written = true;
        } finally {
            if (!written) {
                Files.deleteIfExists(temporary);
            }
        }
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        return target;
    }

    public static Capture read(Path path) throws IOException {
        CompoundTag root = NbtIo.readCompressed(path, NbtAccounter.create(MAX_CHECKPOINT_BYTES));
        CompoundTag chunks = root.getCompound("Chunks").orElseThrow(() -> new IOException("Missing chunk map"));
        int regionShift = root.getInt("RegionShift");
        int regionSize = regionShift >= 0 && regionShift <= 10 ? 1 << regionShift : 0;
        if (root.getInt("Format") != FORMAT || root.getString("World").isEmpty()
                || root.getLong("Epoch") <= 0 || regionSize == 0
                || root.getInt("ChunkCount") != regionSize * regionSize
                || chunks.size() != root.getInt("ChunkCount")) {
            throw new IOException("Invalid Loom Region checkpoint");
        }
        int lowerX = root.getInt("RegionX") * regionSize;
        int lowerZ = root.getInt("RegionZ") * regionSize;
        for (String key : chunks.keySet()) {
            final long packed;
            try {
                packed = Long.parseLong(key);
            } catch (NumberFormatException exception) {
                throw new IOException("Invalid chunk key in Loom Region checkpoint", exception);
            }
            int chunkX = ChunkPos.getX(packed);
            int chunkZ = ChunkPos.getZ(packed);
            if (chunkX < lowerX || chunkX >= lowerX + regionSize || chunkZ < lowerZ || chunkZ >= lowerZ + regionSize) {
                throw new IOException("Chunk is outside the declared Region");
            }
            CompoundTag entry = chunks.getCompound(key).orElseThrow(() -> new IOException("Invalid chunk entry"));
            CompoundTag chunk = entry.getCompound("Chunk").orElseThrow(() -> new IOException("Missing chunk NBT"));
            if (chunk.getInt("xPos") != chunkX || chunk.getInt("zPos") != chunkZ) {
                throw new IOException("Chunk NBT coordinates do not match its key");
            }
            if ((entry.contains("Entities") && !(entry.get("Entities") instanceof CompoundTag))
                    || (entry.contains("POI") && !(entry.get("POI") instanceof CompoundTag))) {
                throw new IOException("Invalid entity or POI NBT");
            }
        }
        String checksum = root.getString("Checksum");
        if (checksum.isEmpty() || !MessageDigest.isEqual(checksum.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                checksum(root).getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
            throw new IOException("Loom Region checkpoint checksum mismatch");
        }
        return new Capture(root, root.getInt("ChunkCount"));
    }

    private static String checksum(CompoundTag root) {
        CompoundTag unsigned = root.copy();
        unsigned.remove("Checksum");
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            NbtIo.write((CompoundTag) canonical(unsigned), new DataOutputStream(bytes));
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (IOException | NoSuchAlgorithmException exception) {
            throw new IllegalStateException("cannot checksum Loom Region checkpoint", exception);
        }
    }

    private static Tag canonical(Tag tag) {
        if (tag instanceof CompoundTag compound) {
            Map<String, Tag> sorted = new TreeMap<>();
            for (Map.Entry<String, Tag> entry : compound.entrySet()) {
                sorted.put(entry.getKey(), canonical(entry.getValue()));
            }
            return new CompoundTag(sorted);
        }
        if (tag instanceof ListTag list) {
            ListTag sorted = new ListTag();
            for (Tag entry : list) {
                sorted.add(canonical(entry));
            }
            return sorted;
        }
        return tag.copy();
    }

    public record Capture(CompoundTag data, int chunks) {
        public Capture {
            data = data.copy();
            if (chunks <= 0 || data.getInt("ChunkCount") != chunks
                    || data.getCompound("Chunks").map(CompoundTag::size).orElse(-1) != chunks) {
                throw new IllegalArgumentException("invalid checkpoint chunk count");
            }
            String expected = checksum(data);
            String actual = data.getString("Checksum");
            if (actual.isEmpty()) {
                data.putString("Checksum", expected);
            } else if (!MessageDigest.isEqual(actual.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                    expected.getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                throw new IllegalArgumentException("checkpoint checksum mismatch");
            }
        }

        public long epoch() {
            return data.getLong("Epoch");
        }

        public String world() {
            return data.getString("World");
        }

        @Override
        public CompoundTag data() {
            return data.copy();
        }
    }
}
