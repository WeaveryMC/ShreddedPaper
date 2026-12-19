package io.multipaper.shreddedpaper.loom;

import net.minecraft.SharedConstants;
import net.minecraft.nbt.CompoundTag;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreCodecTest {
    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void compressedRoundTripPreservesRealChunkFields() throws Exception {
        CompoundTag chunk = validChunk(8, -8);
        CompoundTag nested = new CompoundTag();
        nested.putString("fixture", "stone");
        chunk.put("Nested", nested);

        byte[] encoded = LoomWorldStoreCodec.encode(chunk);
        CompoundTag decoded = LoomWorldStoreCodec.decode(encoded, 8, -8);

        assertEquals(chunk, decoded);
        assertTrue(encoded.length > 0 && encoded.length <= LoomWorldStoreCodec.MAX_PAYLOAD_BYTES);
    }

    @Test
    void rejectsWrongCoordinatesAndUnsupportedDataVersions() throws Exception {
        CompoundTag wrongCoordinates = validChunk(0, 0);
        byte[] encodedCoordinates = LoomWorldStoreCodec.encode(wrongCoordinates);
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(encodedCoordinates, 1, 0));

        CompoundTag newer = validChunk(0, 0);
        newer.putInt(SharedConstants.DATA_VERSION_TAG,
                SharedConstants.getCurrentVersion().dataVersion().version() + 1);
        byte[] encodedNewer = LoomWorldStoreCodec.encode(newer);
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(encodedNewer, 0, 0));

        CompoundTag missing = validChunk(0, 0);
        missing.remove(SharedConstants.DATA_VERSION_TAG);
        byte[] encodedMissing = LoomWorldStoreCodec.encode(missing);
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(encodedMissing, 0, 0));
    }

    @Test
    void requiresAUniqueNonZeroProbeMarker() throws Exception {
        CompoundTag missing = validChunk(0, 0);
        missing.remove(LoomWorldStoreProbe.MARKER_TAG);
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(LoomWorldStoreCodec.encode(missing), 0, 0));

        CompoundTag zero = validChunk(0, 0);
        zero.putString(LoomWorldStoreProbe.MARKER_TAG, new UUID(0L, 0L).toString());
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(LoomWorldStoreCodec.encode(zero), 0, 0));
    }

    @Test
    void onlinePayloadDecodeDoesNotRequireAProbeMarkerOrChunkCoordinates() throws Exception {
        CompoundTag chunk = validChunk(8, -8);
        chunk.remove(LoomWorldStoreProbe.MARKER_TAG);
        assertEquals(chunk, LoomWorldStoreCodec.decodePayload(LoomWorldStoreCodec.encode(chunk), 8, -8));

        CompoundTag component = new CompoundTag();
        component.putString("Entities", "entity payload without chunk coordinates");
        byte[] encoded = LoomWorldStoreCodec.encode(component);
        assertEquals(component, LoomWorldStoreCodec.decodeComponentPayload(encoded));
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decodeComponentPayload(new byte[0]));
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decodePayload(encoded, 8, -8));
    }

    @Test
    void enforcesTheFourMiBCompressedPayloadLimit() {
        CompoundTag chunk = validChunk(0, 0);
        byte[] incompressible = new byte[LoomWorldStoreCodec.MAX_PAYLOAD_BYTES + 64 * 1024];
        new Random(8675309L).nextBytes(incompressible);
        chunk.putByteArray("Oversize", incompressible);

        IOException exception = assertThrows(IOException.class, () -> LoomWorldStoreCodec.encode(chunk));
        assertTrue(exception.getMessage().contains("4 MiB"));
        assertThrows(IOException.class, () -> LoomWorldStoreCodec.decode(
                new byte[LoomWorldStoreCodec.MAX_PAYLOAD_BYTES + 1], 0, 0));
    }

    private static CompoundTag validChunk(int chunkX, int chunkZ) {
        CompoundTag chunk = new CompoundTag();
        chunk.putInt("xPos", chunkX);
        chunk.putInt("zPos", chunkZ);
        chunk.putInt(SharedConstants.DATA_VERSION_TAG,
                SharedConstants.getCurrentVersion().dataVersion().version());
        chunk.putString(LoomWorldStoreProbe.MARKER_TAG,
                UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7").toString());
        return chunk;
    }
}
