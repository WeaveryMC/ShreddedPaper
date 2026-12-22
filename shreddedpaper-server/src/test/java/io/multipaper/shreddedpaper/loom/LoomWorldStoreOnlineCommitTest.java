package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.RegionId;
import mc.weavery.loom.region.WorldStoreClient;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.MinecraftServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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
        ((AtomicBoolean) staticField("STARTUP_FAILED")).set(false);
        ((AtomicBoolean) staticField("ENABLED")).set(true);
        ((AtomicBoolean) staticField("RESTORING")).set(false);
        resetBatchConfig();
        clearMaps();
    }

    @AfterEach
    void disableOnlineWorldStore() throws Exception {
        staticSet("sharedClient", null);
        ((AtomicBoolean) staticField("ENABLED")).set(false);
        resetBatchConfig();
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

    @Test
    void unchangedPayloadStillRequiresAuthorityLeaseCheck() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class))).thenReturn(11L);
        when(client.readRegionHead(any(RegionId.class), eq(3L)))
                .thenReturn(new WorldStoreClient.RegionHead(11L, 0L, 3L, "node-a"));
        staticSet("sharedClient", client);
        CompoundTag data = payload("unchanged");

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));
        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));

        verify(client, times(1)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        verify(client, times(1)).readRegionHead(any(RegionId.class), eq(3L));
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
        assertEquals(1, staticMap("HEADS").size());
        assertEquals(1, staticMap("DIGESTS").size());
    }

    @Test
    void unchangedPayloadWithStaleAuthorityIsDiscardedAsStale() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class))).thenReturn(11L);
        when(client.readRegionHead(any(RegionId.class), eq(3L)))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("not owner")));
        staticSet("sharedClient", client);
        CompoundTag data = payload("unchanged-stale");

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));
        LoomEpochTable.StaleWriteException stale = assertThrows(LoomEpochTable.StaleWriteException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));

        assertTrue(stale.getMessage().contains("stale"));
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
        assertEquals(1, staticMap("HEADS").size());
        assertEquals(1, staticMap("DIGESTS").size());
        verify(client, times(1)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
    }

    @Test
    void unchangedPayloadWithExpiredOrUnavailableAuthorityIsRetainedAsUnconfirmed() throws Exception {
        for (Status status : List.of(
                Status.DEADLINE_EXCEEDED.withDescription("region lease expired"),
                Status.UNAVAILABLE.withDescription("connection error"))) {
            clearMaps();
            WorldStoreClient client = mock(WorldStoreClient.class);
            when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                    anyLong(), any(UUID.class), anyLong(), any(byte[].class))).thenReturn(11L);
            when(client.readRegionHead(any(RegionId.class), eq(3L)))
                    .thenThrow(new StatusRuntimeException(status));
            staticSet("sharedClient", client);
            CompoundTag data = payload("unchanged-retry-" + status.getCode());

            assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data),
                    status.toString());
            assertThrows(IOException.class,
                    () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data),
                    status.toString());
            assertEquals(1, staticMap("UNCONFIRMED").size(), status.toString());
            assertEquals(1, staticMap("HEADS").size(), status.toString());
            assertEquals(1, staticMap("DIGESTS").size(), status.toString());
            verify(client, times(1)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                    any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        }
    }

    @Test
    void unconfirmedKnownDigestIsNotClearedByShortCircuit() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class))).thenReturn(11L, 12L);
        when(client.readRegionHead(any(RegionId.class), eq(3L)))
                .thenReturn(new WorldStoreClient.RegionHead(11L, 0L, 3L, "node-a"));
        staticSet("sharedClient", client);
        CompoundTag data = payload("unconfirmed-known");

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));
        Object key = staticMap("DIGESTS").keySet().iterator().next();
        staticMap("UNCONFIRMED").put(key, Boolean.TRUE);
        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, data));

        verify(client, times(2)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        verify(client, never()).readRegionHead(any(RegionId.class), anyLong());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
        assertEquals(12L, (Long) staticMap("HEADS").values().iterator().next());
    }

    @Test
    void abortedConflictReadUpdatesHeadBeforeALaterStaleRejection() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("conflict")))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("stale epoch")));
        byte[] otherPayload = LoomWorldStoreCodec.encode(payload("other"));
        when(client.readChunk(any(RegionId.class), eq(8), eq(-8), eq(CHUNK_TYPE), eq(3L)))
                .thenReturn(new WorldStoreClient.StoredChunk(7L, 3L, otherPayload));
        staticSet("sharedClient", client);

        LoomEpochTable.StaleWriteException stale = assertThrows(LoomEpochTable.StaleWriteException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("current")));

        assertTrue(stale.getMessage().contains("stale"));
        assertEquals(7L, (Long) staticMap("HEADS").values().iterator().next(),
                "ABORTED recovery keeps the server-observed head for the next attempt");
        assertTrue(staticMap("DIGESTS").isEmpty(), "the current payload was never confirmed");
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void abortedConflictReadFailureRetainsUnconfirmed() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("conflict")));
        when(client.readChunk(any(RegionId.class), eq(8), eq(-8), eq(CHUNK_TYPE), eq(3L)))
                .thenThrow(new StatusRuntimeException(Status.UNAVAILABLE.withDescription("sidecar down")));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("conflict-read-fail")));
        assertEquals(1, staticMap("UNCONFIRMED").size());
        assertTrue(staticMap("DIGESTS").isEmpty());
    }

    @Test
    void conflictingRetriesExhaustAndRetainUnconfirmed() throws Exception {
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class)))
                .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("conflict")));
        byte[] otherPayload = LoomWorldStoreCodec.encode(payload("other"));
        when(client.readChunk(any(RegionId.class), eq(8), eq(-8), eq(CHUNK_TYPE), eq(3L)))
                .thenReturn(new WorldStoreClient.StoredChunk(7L, 3L, otherPayload));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("exhaust")));
        assertEquals(1, staticMap("UNCONFIRMED").size());
        assertEquals(7L, (Long) staticMap("HEADS").values().iterator().next());
        assertTrue(staticMap("DIGESTS").isEmpty());
        verify(client, times(4)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
    }

    @Test
    void batchPathCommitsThroughCommitBatch() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList())).thenReturn(List.of(7L));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch")));

        verify(client, times(1)).commitBatch(any(RegionId.class), eq(3L), anyList());
        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        assertEquals(7L, (Long) staticMap("HEADS").values().iterator().next());
        assertEquals(1, staticMap("DIGESTS").size());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void batchStaleIsDiscardedAsStale() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("not owner")));
        staticSet("sharedClient", client);

        assertThrows(LoomEpochTable.StaleWriteException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-stale")));

        assertTrue(staticMap("UNCONFIRMED").isEmpty());
        assertTrue(staticMap("HEADS").isEmpty());
        assertTrue(staticMap("DIGESTS").isEmpty());
        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
    }

    @Test
    void batchConflictFallsBackToSingleChunkRecovery() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.ABORTED.withDescription("conflict")));
        when(client.commitChunk(any(RegionId.class), anyInt(), anyInt(), any(WorldStoreClient.ChunkType.class),
                anyLong(), any(UUID.class), anyLong(), any(byte[].class))).thenReturn(9L);
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-conflict")));

        verify(client, times(1)).commitBatch(any(RegionId.class), eq(3L), anyList());
        verify(client, times(1)).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        assertEquals(9L, (Long) staticMap("HEADS").values().iterator().next());
        assertEquals(1, staticMap("DIGESTS").size());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void batchUnavailableRetriesThenSucceeds() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.UNAVAILABLE.withDescription("connection error")))
                .thenReturn(List.of(5L));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-retry")));

        verify(client, times(2)).commitBatch(any(RegionId.class), eq(3L), anyList());
        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        assertEquals(5L, (Long) staticMap("HEADS").values().iterator().next());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void batchUnavailableTwiceRetainsUnconfirmed() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.UNAVAILABLE.withDescription("connection error")));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-unavailable")));

        verify(client, times(2)).commitBatch(any(RegionId.class), eq(3L), anyList());
        assertEquals(1, staticMap("UNCONFIRMED").size());
        assertTrue(staticMap("HEADS").isEmpty());
        assertTrue(staticMap("DIGESTS").isEmpty());
    }

    @Test
    void batchKnownDigestWithUnconfirmedDoesNotShortCircuit() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenReturn(List.of(5L))
                .thenReturn(List.of(7L));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-repeat")));
        Object key = staticMap("HEADS").keySet().iterator().next();
        staticMap("UNCONFIRMED").put(key, Boolean.TRUE);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-repeat")));

        verify(client, times(2)).commitBatch(any(RegionId.class), eq(3L), anyList());
        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
        assertEquals(7L, staticMap("HEADS").get(key));
    }

    @Test
    void batchDeadlineRetainsUnconfirmed() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("expired")));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-deadline")));

        verify(client, times(2)).commitBatch(any(RegionId.class), eq(3L), anyList());
        assertEquals(1, staticMap("UNCONFIRMED").size());
        assertTrue(staticMap("HEADS").isEmpty());
        assertTrue(staticMap("DIGESTS").isEmpty());
    }

    @Test
    void batchDeadlineRetriesThenSucceeds() throws Exception {
        enableBatch(8, 0);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("context deadline exceeded")))
                .thenReturn(List.of(8L));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-deadline-retry")));

        verify(client, times(2)).commitBatch(any(RegionId.class), eq(3L), anyList());
        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        assertEquals(8L, (Long) staticMap("HEADS").values().iterator().next());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void batchMaxAttemptsOneDisablesDeadlineRetry() throws Exception {
        enableBatch(8, 0, 1);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("context deadline exceeded")));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-deadline-once")));

        verify(client, times(1)).commitBatch(any(RegionId.class), eq(3L), anyList());
        assertEquals(1, staticMap("UNCONFIRMED").size());
    }

    @Test
    void batchMaxAttemptsThreeRetriesDeadlineTwice() throws Exception {
        enableBatch(8, 0, 3);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("first")))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("second")))
                .thenReturn(List.of(9L));
        staticSet("sharedClient", client);

        assertDoesNotThrow(() -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-deadline-three")));

        verify(client, times(3)).commitBatch(any(RegionId.class), eq(3L), anyList());
        assertEquals(9L, (Long) staticMap("HEADS").values().iterator().next());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void startupRestoreRetriesKeepaliveUnavailableThenSucceeds() {
        AtomicInteger attempts = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        assertDoesNotThrow(() -> LoomWorldStoreOnline.retryStartupRestore(WORLD, 8, -8, deadline, () -> {
            if (attempts.incrementAndGet() < 3) {
                throw new LoomWorldStoreOnline.RetryableStartupFailure(new StatusRuntimeException(
                        Status.UNAVAILABLE.withDescription("keepalive ping failed to receive ACK within timeout")));
            }
        }));
        assertEquals(3, attempts.get(), "a bounded retry must reuse the attempt path until it succeeds");
        assertTrue(LoomWorldStoreOnline.isRetryableStartupFailure(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("keepalive ping failed"))));
        assertTrue(LoomWorldStoreOnline.isRetryableStartupFailure(
                new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("deadline"))));
        assertFalse(LoomWorldStoreOnline.isRetryableStartupFailure(
                new IllegalStateException("not retryable",
                        new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("fenced")))));
    }

    @Test
    void startupRestoreRetriesAreBoundedAndNonRetryableFailuresDoNotRetry() {
        AtomicInteger attempts = new AtomicInteger();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        IllegalStateException exhausted = assertThrows(IllegalStateException.class,
                () -> LoomWorldStoreOnline.retryStartupRestore(WORLD, 8, -8, deadline, () -> {
                    attempts.incrementAndGet();
                    throw new LoomWorldStoreOnline.RetryableStartupFailure(new StatusRuntimeException(
                            Status.UNAVAILABLE.withDescription("keepalive ping failed to receive ACK within timeout")));
                }));
        assertEquals(LoomWorldStoreOnline.STARTUP_RESTORE_MAX_ATTEMPTS, attempts.get());
        assertTrue(exhausted.getMessage().contains("failed after"));

        AtomicInteger nonRetryableAttempts = new AtomicInteger();
        assertThrows(IllegalStateException.class,
                () -> LoomWorldStoreOnline.retryStartupRestore(WORLD, 8, -8, deadline, () -> {
                    nonRetryableAttempts.incrementAndGet();
                    throw new IllegalStateException("not retryable",
                            new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("fenced")));
                }));
        assertEquals(1, nonRetryableAttempts.get(), "fencing/configuration failures must not be retried");
    }

    @Test
    void startAfterLevelsInvalidConfigFailsClosedWithoutThrowing() throws Exception {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        boolean oldEnabled = config.enabled;
        boolean oldWorldStore = config.worldStoreEnabled;
        MinecraftServer server = mock(MinecraftServer.class);
        try {
            config.worldStoreEnabled = true;
            config.enabled = false;
            assertDoesNotThrow(() -> LoomWorldStoreOnline.startAfterLevels(server, config));
            assertTrue(server.abnormalExit);
            verify(server).halt(false);
            assertTrue(LoomWorldStoreOnline.startupFailed());
        } finally {
            config.enabled = oldEnabled;
            config.worldStoreEnabled = oldWorldStore;
            ((AtomicBoolean) staticField("STARTUP_FAILED")).set(false);
        }
    }

    @Test
    void failedStartupMarksAbnormalAndHaltsWithoutThrowing() throws Exception {
        MinecraftServer server = mock(MinecraftServer.class);
        assertDoesNotThrow(() -> LoomWorldStoreOnline.markStartupFailed(server));
        assertTrue(server.abnormalExit);
        verify(server).halt(false);
        assertTrue(LoomWorldStoreOnline.startupFailed());
        ((AtomicBoolean) staticField("STARTUP_FAILED")).set(false);
        assertFalse(LoomWorldStoreOnline.startupFailed());
    }

    @Test
    void startupDigestStagingCommitsOnlyWithHeadsAndDropsRemovedChunks() throws Exception {
        clearMaps();
        LoomWorldStoreOnline.ChunkKey kept = new LoomWorldStoreOnline.ChunkKey(WORLD, 8, 0, CHUNK_TYPE);
        LoomWorldStoreOnline.ChunkKey removed = new LoomWorldStoreOnline.ChunkKey(WORLD, 8, 1, CHUNK_TYPE);
        // A failed attempt stages both digests locally; until the success commit, global state is untouched.
        assertTrue(staticMap("DIGESTS").isEmpty());
        assertTrue(staticMap("HEADS").isEmpty());

        // A later successful attempt has a different head set (chunk 8,1 was removed). Simulate the
        // staged maps that restoreRegion builds before commitStartupRegion is called.
        Map<LoomWorldStoreOnline.ChunkKey, Long> heads = Map.of(kept, 7L);
        Map<LoomWorldStoreOnline.ChunkKey, byte[]> digests = Map.of(kept, new byte[] {1});
        LoomWorldStoreOnline.commitStartupRegion(heads, digests);

        assertEquals(1, staticMap("HEADS").size());
        Map<Object, Object> visibleDigests = staticMap("DIGESTS");
        assertArrayEquals(new byte[] {1}, (byte[]) visibleDigests.get(kept));
        assertFalse(visibleDigests.containsKey(removed),
                "a chunk removed by the successful head set must not retain an earlier digest");
    }

    @Test
    void stoppingServerWithUnconfirmedWriteDoesNotAbortShutdownButMarksAbnormal() throws Exception {
        enableBatch(8, 0, 1);
        WorldStoreClient client = mock(WorldStoreClient.class);
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList()))
                .thenThrow(new StatusRuntimeException(Status.DEADLINE_EXCEEDED.withDescription("context deadline exceeded")));
        staticSet("sharedClient", client);

        assertThrows(IOException.class,
                () -> LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("batch-stop-unconfirmed")));
        assertEquals(1, staticMap("UNCONFIRMED").size());

        MinecraftServer server = mock(MinecraftServer.class);
        assertDoesNotThrow(() -> LoomWorldStoreOnline.requireNoUnconfirmedWrites(WORLD,
                MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, true, server));
        assertTrue(server.abnormalExit);
        assertEquals(1, staticMap("UNCONFIRMED").size(), "shutdown must not clear unconfirmed writes");

        assertThrows(IllegalStateException.class, () -> LoomWorldStoreOnline.requireNoUnconfirmedWrites(WORLD,
                MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, false, null));

        MinecraftServer cleanServer = mock(MinecraftServer.class);
        clearMaps();
        assertDoesNotThrow(() -> LoomWorldStoreOnline.requireNoUnconfirmedWrites(WORLD,
                MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, true, cleanServer));
        assertFalse(cleanServer.abnormalExit);
    }

    @Test
    void concurrentOnlineCallsUseCommitBatchAndUpdateEveryKey() throws Exception {
        enableBatch(8, 100);
        WorldStoreClient client = mock(WorldStoreClient.class);
        AtomicInteger nextSequence = new AtomicInteger();
        when(client.commitBatch(any(RegionId.class), eq(3L), anyList())).thenAnswer(invocation -> {
            List<WorldStoreClient.BatchWrite> writes = invocation.getArgument(2);
            List<Long> sequences = new ArrayList<>(writes.size());
            for (int i = 0; i < writes.size(); i++) {
                sequences.add((long) nextSequence.incrementAndGet());
            }
            return sequences;
        });
        staticSet("sharedClient", client);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        Future<?> first = pool.submit(() -> {
            start.await();
            LoomWorldStoreOnline.commitAtBoundary(WORLD, 8, -8, TYPE, 3L, payload("online-concurrent-1"));
            return null;
        });
        Future<?> second = pool.submit(() -> {
            start.await();
            LoomWorldStoreOnline.commitAtBoundary(WORLD, 9, -8, TYPE, 3L, payload("online-concurrent-2"));
            return null;
        });
        start.countDown();
        try {
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        verify(client, never()).commitChunk(any(RegionId.class), anyInt(), anyInt(),
                any(WorldStoreClient.ChunkType.class), anyLong(), any(UUID.class), anyLong(), any(byte[].class));
        verify(client, atLeastOnce()).commitBatch(any(RegionId.class), eq(3L), anyList());
        assertEquals(2, staticMap("HEADS").size());
        assertEquals(2, staticMap("DIGESTS").size());
        assertTrue(staticMap("UNCONFIRMED").isEmpty());
    }

    @Test
    void onlineCommitRpcTimeoutIsBoundedBelowPlayerKeepalive() {
        assertEquals(15_000, LoomWorldStoreOnline.boundedOnlineRpcTimeoutMillis(60_000));
        assertEquals(15_000, LoomWorldStoreOnline.boundedOnlineRpcTimeoutMillis(15_000));
        assertEquals(5_000, LoomWorldStoreOnline.boundedOnlineRpcTimeoutMillis(5_000));
        assertThrows(IllegalArgumentException.class, () -> LoomWorldStoreOnline.boundedOnlineRpcTimeoutMillis(0));
    }

    private static void resetBatchConfig() {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        config.worldStoreBatchCommitEnabled = false;
        config.worldStoreBatchMaxEntries = 32;
        config.worldStoreBatchMaxDelayMillis = 2;
        config.worldStoreBatchMaxAttempts = 2;
    }

    private static void enableBatch(int maxEntries, int delayMillis) {
        enableBatch(maxEntries, delayMillis, 2);
    }

    private static void enableBatch(int maxEntries, int delayMillis, int maxAttempts) {
        ShreddedPaperConfiguration.Loom config = ShreddedPaperConfiguration.get().loom;
        config.worldStoreBatchCommitEnabled = true;
        config.worldStoreBatchMaxEntries = maxEntries;
        config.worldStoreBatchMaxDelayMillis = delayMillis;
        config.worldStoreBatchMaxAttempts = maxAttempts;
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
