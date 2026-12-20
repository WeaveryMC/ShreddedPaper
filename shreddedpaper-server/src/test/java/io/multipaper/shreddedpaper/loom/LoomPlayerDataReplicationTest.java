package io.multipaper.shreddedpaper.loom;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.PlayerDataQueryView;
import mc.weavery.loom.region.PlayerDataRecordView;
import mc.weavery.loom.region.PlayerSessionClient;
import mc.weavery.loom.region.PlayerSessionView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(10)
final class LoomPlayerDataReplicationTest {
    private static final UUID PLAYER = UUID.fromString("123e4567-e89b-42d3-a456-426614174000");
    private static final String NODE_A = "node-a";
    private static final String NODE_B = "node-b";
    private static final String CHECKSUM = "a".repeat(64);
    private static final String REGION_WORLD = "minecraft:overworld";
    private static final String TRANSFER = "0123456789abcdef0123456789abcdef";

    @Test
    void newPlayerAcquiresOnlyWhenNoPlayerDataExists() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(notFound());
        when(client.queryPlayerData(PLAYER)).thenThrow(notFound());
        when(client.acquire(PLAYER)).thenReturn(active(NODE_A, 1));

        PlayerSessionView session = LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER);

        assertEquals(NODE_A, session.ownerNodeId());
        assertEquals(1, session.sessionEpoch());
        verify(client).query(PLAYER);
        verify(client).queryPlayerData(PLAYER);
        verify(client).acquire(PLAYER);
        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void missingSessionWithPlayerDataClaimsRecordedRegionInsteadOfAcquire() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(notFound());
        when(client.queryPlayerData(PLAYER)).thenReturn(queryWithoutSession(
                record(3, NODE_A, 1, REGION_WORLD, 100, 100)));
        when(client.claim(PLAYER, REGION_WORLD, 100, 100)).thenReturn(active(NODE_A, 1));

        PlayerSessionView session = LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER);

        assertEquals(NODE_A, session.ownerNodeId());
        assertEquals(1, session.sessionEpoch());
        verify(client).claim(PLAYER, REGION_WORLD, 100, 100);
        verify(client, never()).acquire(any());
        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void missingSessionWithRegionlessPlayerDataFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(notFound());
        when(client.queryPlayerData(PLAYER)).thenReturn(queryWithoutSession(
                record(1, NODE_A, 1, "", 0, 0)));

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER));

        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).acquire(any());
    }

    @Test
    void sessionAppearingDuringClaimDiscoveryFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(notFound());
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                record(1, NODE_A, 1, REGION_WORLD, 100, 100), NODE_A, 1,
                PlayerSessionView.State.ACTIVE));

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER));

        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).acquire(any());
    }

    @Test
    void claimFailureFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(notFound());
        when(client.queryPlayerData(PLAYER)).thenReturn(queryWithoutSession(
                record(1, NODE_A, 1, REGION_WORLD, 100, 100)));
        when(client.claim(PLAYER, REGION_WORLD, 100, 100))
                .thenThrow(new StatusRuntimeException(Status.PERMISSION_DENIED.withDescription("no lease")));

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER));

        assertTrue(failure.getMessage().contains("PERMISSION_DENIED"), failure.getMessage());
        verify(client, never()).acquire(any());
    }

    @Test
    void activeOwnerOnThisNodeNeedsNoTakeover() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        PlayerSessionView owned = active(NODE_A, 3);
        when(client.query(PLAYER)).thenReturn(owned);

        PlayerSessionView session = LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER);

        assertEquals(owned, session);
        verify(client, never()).acquire(any());
        verify(client, never()).queryPlayerData(any());
        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void activeOwnerOnAnotherNodeTakesOverWithRecordedRegion() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(active(NODE_A, 1));
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                record(1, NODE_A, 1, REGION_WORLD, 100, 100), NODE_A, 1,
                PlayerSessionView.State.ACTIVE));
        when(client.takeover(PLAYER, 1L, REGION_WORLD, 100, 100)).thenReturn(active(NODE_B, 2));

        PlayerSessionView session = LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER);

        assertEquals(NODE_B, session.ownerNodeId());
        assertEquals(2, session.sessionEpoch());
        verify(client).takeover(PLAYER, 1L, REGION_WORLD, 100, 100);
        verify(client, never()).acquire(any());
        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
    }

    @Test
    void takeoverRequiresRecordedRegion() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(active(NODE_A, 1));
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                record(1, NODE_A, 1, "", 0, 0), NODE_A, 1, PlayerSessionView.State.ACTIVE));

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER));

        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void takeoverFailsClosedWhenRecordIsMissing() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(active(NODE_A, 1));
        when(client.queryPlayerData(PLAYER)).thenThrow(notFound());

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER));

        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void nonActiveSessionFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(transferred(PlayerSessionView.State.SEALING, NODE_A, 1));

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER));

        verify(client, never()).acquire(any());
        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void activeTransferTombstoneFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        PlayerSessionView tombstone = new PlayerSessionView(1, PLAYER, 2, NODE_B,
                PlayerSessionView.State.ACTIVE, NODE_A, NODE_B, TRANSFER, 1, CHECKSUM, 3, true);
        when(client.query(PLAYER)).thenReturn(tombstone);

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER));

        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void takeoverPermissionDeniedFailsClosed() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenReturn(active(NODE_A, 1));
        when(client.queryPlayerData(PLAYER)).thenReturn(new PlayerDataQueryView(
                record(1, NODE_A, 1, REGION_WORLD, 100, 100), NODE_A, 1,
                PlayerSessionView.State.ACTIVE));
        when(client.takeover(PLAYER, 1L, REGION_WORLD, 100, 100))
                .thenThrow(new StatusRuntimeException(Status.PERMISSION_DENIED.withDescription("not the Region owner")));

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_B, PLAYER));

        assertTrue(failure.getMessage().contains("PERMISSION_DENIED"), failure.getMessage());
        verify(client).takeover(PLAYER, 1L, REGION_WORLD, 100, 100);
    }

    @Test
    void sessionQueryFailureFailsClosedWithoutAcquire() {
        PlayerSessionClient client = mock(PlayerSessionClient.class);
        when(client.query(PLAYER)).thenThrow(new StatusRuntimeException(Status.UNAVAILABLE));

        assertThrows(IllegalStateException.class,
                () -> LoomPlayerDataReplication.ensureSessionOwnership(client, NODE_A, PLAYER));

        verify(client, never()).acquire(any());
        verify(client, never()).claim(any(), anyString(), anyInt(), anyInt());
        verify(client, never()).takeover(any(), anyLong(), anyString(), anyInt(), anyInt());
    }

    @Test
    void publishFailureClassificationRetriesOnlyConflictsAndStopsOnFences() {
        assertEquals(LoomPlayerDataReplication.PublishFailure.VERSION_CONFLICT,
                LoomPlayerDataReplication.classifyPublishFailure(
                        new StatusRuntimeException(Status.ABORTED.withDescription("version_conflict"))));
        assertEquals(LoomPlayerDataReplication.PublishFailure.FENCED,
                LoomPlayerDataReplication.classifyPublishFailure(
                        new StatusRuntimeException(Status.FAILED_PRECONDITION.withDescription("not_owner"))));
        assertEquals(LoomPlayerDataReplication.PublishFailure.FENCED,
                LoomPlayerDataReplication.classifyPublishFailure(
                        new StatusRuntimeException(Status.PERMISSION_DENIED.withDescription("unauthorized Region"))));
        assertEquals(LoomPlayerDataReplication.PublishFailure.FAILED,
                LoomPlayerDataReplication.classifyPublishFailure(
                        new StatusRuntimeException(Status.UNAVAILABLE.withDescription("sidecar unavailable"))));
        assertEquals(LoomPlayerDataReplication.PublishFailure.FAILED,
                LoomPlayerDataReplication.classifyPublishFailure(
                        new StatusRuntimeException(Status.INVALID_ARGUMENT.withDescription("bad request"))));
    }

    private static StatusRuntimeException notFound() {
        return new StatusRuntimeException(Status.NOT_FOUND);
    }

    private static PlayerSessionView active(String owner, long epoch) {
        return new PlayerSessionView(1, PLAYER, epoch, owner, PlayerSessionView.State.ACTIVE,
                "", "", "", 0, "", 0, false);
    }

    private static PlayerSessionView transferred(PlayerSessionView.State state, String owner, long epoch) {
        return new PlayerSessionView(1, PLAYER, epoch, owner, state,
                NODE_A, NODE_B, TRANSFER, 1, "", 0, false);
    }

    private static PlayerDataQueryView queryWithoutSession(PlayerDataRecordView record) {
        return new PlayerDataQueryView(record, "", 0, null);
    }

    private static PlayerDataRecordView record(int version, String owner, long epoch,
                                                String regionWorld, int regionX, int regionZ) {
        return new PlayerDataRecordView(2, PLAYER, version, owner, owner, epoch, CHECKSUM, 1,
                version > 1 ? version - 1 : 0, version > 1 ? CHECKSUM : "", regionWorld, regionX, regionZ);
    }
}

@Suite
@SelectClasses(LoomPlayerDataReplicationTest.class)
final class LoomPlayerDataReplicationTestSuite {
}
