package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class LoomWorldStoreOnlineCommitTest {
    private static final String WORLD = "minecraft:overworld";
    private static final MoonriseRegionFileIO.RegionFileType TYPE = MoonriseRegionFileIO.RegionFileType.CHUNK_DATA;
    private static final WorldStoreClient.ChunkType CHUNK_TYPE = WorldStoreClient.ChunkType.CHUNK_DATA;

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @BeforeEach
    void enableOnlineWorldStore() throws Exception {
        staticSet("sharedClient", null);
        ((AtomicBoolean) staticField("ENABLED")).set(true);
        ((AtomicBoolean) staticField("RESTORING")).set(false);
        clearMaps();
    }

    @AfterEach
    void disableOnlineWorldStore() throws Exception {
        staticSet("sharedClient", null);
        ((AtomicBoolean) staticField("ENABLED")).set(false);
        clearMaps();
    }

    @Test
    void failedPreconditionIsAStaleDiscardAndNotAnUnconfirmedWrite() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("stale epoch")));
        staticSet("sharedClient", client);

        LoomEpochTable.StaleWriteException stale = assertThrows(LoomEpochTable.StaleWriteException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("stale")));
        assertTrue(stale.getMessage().contains("stale"));
        assertTrue(staticMap("UNCONFIRMED").isEmpty(), "stale discard must not be retained as unconfirmed");
        assertTrue(staticMap("HEADS").isEmpty());
        assertTrue(staticMap("DIGESTS").isEmpty());
    }

    @Test
    void deadlineAndTransportFailuresAreRetainedAndMarkedUnconfirmed() throws Exception {
        for (Status status : List.of(
                Status.DEADLINE_EXCEEDED.withDescription("region lease expired"),
                Status.UNAVAILABLE.withDescription("connection error"))) {
            clearMaps();
            WorldStoreClient client = mock(WorldStoreClient.class);
            when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                    anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                    .thenThrow(new StatusRuntimeException(status));
            staticSet("sharedClient", client);

            assertThrows(IOException.class,
                    () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("retry")),
                    status.toString());
            assertEquals(1, staticMap("UNCONFIRMED").size(), status.toString());
            assertTrue(staticMap("HEADS").isEmpty(), status.toString());
        }
    }

    @Test
    void abortedConflictRecoversByReadingBackTheCommittedPayload() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        final byte[][] committed = new byte[1][];
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                .thenAnswer(invocation -> {
                    committed[0] = ((byte[]) invocation.getArgument(7)).clone();
                    throw new StatusRuntimeException(Status.ABORTED.withDescription("previous sequence conflict"));
                });
        when(client.readChunk(any(RegionId.class), eq(8), eq(-8), eq(CHUNK_TYPE), eq(3L)))
                .thenAnswer(invocation -> new WorldStoreClient.StoredChunk(42L, 3L, committed[0]));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("conflict")));
        assertEquals(1, staticMap("HEADS").size());
        assertEquals(1, staticMap("DIGESTS").size());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    private static CompoundTag payload(String marker) {
        CompoundTag data = new CompoundTag();
        data.putString("shreddedpaper-test-marker", marker);
        return data;
    }

    private static Object staticField(String name) throws Exception {
        Field field = LoomWorldStoreOnline.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(null);
    }

    private static void staticSet(String name, Object value) throws Exception {
        Field field = LoomWorldStoreOnline.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(null, value);
    }

    @SuppressWarnings("unchecked")
    private static Map<Object, Object> staticMap(String name) throws Exception {
        return (Map<Object, Object>) staticField(name);
    }

    private static void clearMaps() throws Exception {
        staticMap("HEADS").clear();
        staticMap("DIGESTS").clear();
        staticMap("UNCONFIRMED").clear();
    }
}

@Suite
@SelectClasses(LoomWorldStoreOnlineCommitTest.class)
final class LoomWorldStoreOnlineCommitTestSuite {
}
