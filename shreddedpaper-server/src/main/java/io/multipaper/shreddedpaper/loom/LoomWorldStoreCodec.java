package io.multipaper.shreddedpaper.loom;

import net.minecraft.SharedConstants;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.world.level.chunk.storage.SerializableChunkData;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.UUID;

/** Bounded compressed chunk NBT used by the isolated WorldStore probe. */
final class LoomWorldStoreCodec {
    static final int MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;
    private static final long MAX_UNCOMPRESSED_BYTES = 64L * 1024L * 1024L;

    private LoomWorldStoreCodec() {
    }

    static byte[] encode(CompoundTag chunk) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        NbtIo.writeCompressed(chunk, output);
        if (output.size() == 0 || output.size() > MAX_PAYLOAD_BYTES) {
            throw new IOException("WorldStore chunk payload exceeds the 4 MiB limit");
        }
        return output.toByteArray();
    }

    static CompoundTag decode(byte[] payload, int chunkX, int chunkZ) throws IOException {
        CompoundTag chunk = decodePayload(payload, chunkX, chunkZ);
        String marker = chunk.getStringOr(LoomWorldStoreProbe.MARKER_TAG, "");
        final UUID operationId;
        try {
            operationId = UUID.fromString(marker);
        } catch (IllegalArgumentException exception) {
            throw new IOException("WorldStore chunk is missing its unique probe marker", exception);
        }
        if (operationId.getMostSignificantBits() == 0L && operationId.getLeastSignificantBits() == 0L) {
            throw new IOException("WorldStore chunk has a zero probe marker");
        }
        return chunk;
    }

    /** Decodes an entity or POI payload without chunk-coordinate/version assumptions. */
    static CompoundTag decodeComponentPayload(byte[] payload) throws IOException {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IOException("Invalid WorldStore chunk payload size");
        }
        return NbtIo.readCompressed(new ByteArrayInputStream(payload), NbtAccounter.create(MAX_UNCOMPRESSED_BYTES));
    }

    /** Decodes a chunk payload without requiring the probe-only marker. */
    static CompoundTag decodePayload(byte[] payload, int chunkX, int chunkZ) throws IOException {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IOException("Invalid WorldStore chunk payload size");
        }
        CompoundTag chunk = NbtIo.readCompressed(new ByteArrayInputStream(payload),
                NbtAccounter.create(MAX_UNCOMPRESSED_BYTES));
        int dataVersion = chunk.getIntOr(SharedConstants.DATA_VERSION_TAG, -1);
        int currentDataVersion = SharedConstants.getCurrentVersion().dataVersion().version();
        if (dataVersion <= 0 || dataVersion > currentDataVersion) {
            throw new IOException("Unsupported WorldStore chunk data version " + dataVersion
                    + "; current version is " + currentDataVersion);
        }
        if (!SerializableChunkData.getChunkCoordinate(chunk).equals(new net.minecraft.world.level.ChunkPos(chunkX, chunkZ))) {
            throw new IOException("WorldStore chunk NBT coordinates do not match the requested chunk");
        }
        return chunk;
    }
}
