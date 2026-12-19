package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import net.minecraft.network.protocol.common.ServerboundKeepAlivePacket;
import net.minecraft.network.protocol.game.ServerboundClientTickEndPacket;
import net.minecraft.network.protocol.game.ServerboundMovePlayerPacket;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoomPlayerMigrationTest {
    private static final UUID PLAYER = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
    private static final UUID OTHER_PLAYER = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
    private static final RegionId REGION = new RegionId("minecraft:overworld", 100, 100);

    @BeforeAll
    static void bootstrapMinecraft() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @AfterEach
    void clearBarrier() {
        LoomPlayerMigration.clearForTests();
    }

    @Test
    void quiescenceFreezesGameplayButNotConnectionLiveness() {
        LoomPlayerMigration.quiesce(PLAYER, REGION);
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        LoomPlayerMigration.markSealed(PLAYER);
        assertTrue(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(101, 100)));
        assertTrue(LoomPlayerMigration.shouldDropGameplayPacket(PLAYER,
                new ServerboundMovePlayerPacket.PosRot(1.0, 2.0, 3.0, 0.0f, 0.0f, true, false)));
        assertFalse(LoomPlayerMigration.shouldDropGameplayPacket(PLAYER, new ServerboundKeepAlivePacket(1L)));
        assertFalse(LoomPlayerMigration.shouldDropGameplayPacket(PLAYER, ServerboundClientTickEndPacket.INSTANCE));
        assertFalse(LoomPlayerMigration.shouldDropGameplayPacket(OTHER_PLAYER,
                new ServerboundMovePlayerPacket.PosRot(1.0, 2.0, 3.0, 0.0f, 0.0f, true, false)));
    }

    @Test
    void onlySealedSourceSkipsTheThreePlayerSaves() {
        LoomPlayerMigration.quiesce(PLAYER, REGION);
        assertFalse(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        LoomPlayerMigration.markSealed(PLAYER);
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        LoomPlayerMigration.markTargetReady(PLAYER);
        LoomPlayerMigration.markCommitted(PLAYER);
        LoomPlayerMigration.markTransferSent(PLAYER);
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertThrows(IllegalStateException.class, () -> LoomPlayerMigration.markCommitted(PLAYER));
    }

    @Test
    void onePlayerCannotFreezeTwoRegionsButARegionCanShareAPlayerBarrier() {
        LoomPlayerMigration.quiesce(PLAYER, REGION);
        assertThrows(IllegalStateException.class, () -> LoomPlayerMigration.quiesce(PLAYER,
                new RegionId(REGION.world(), 104, 100)));
        LoomPlayerMigration.quiesce(OTHER_PLAYER, REGION);
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(OTHER_PLAYER));
        LoomPlayerMigration.markSealed(PLAYER, "457ef83128fc4c9c8defa24b23324ad2");
        LoomPlayerMigration.markTargetReady(PLAYER);
        LoomPlayerMigration.markCommitted(PLAYER);
        LoomPlayerMigration.markTransferSent(PLAYER);
        LoomPlayerMigration.resumeSourceTickForTransfer(PLAYER);
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        LoomPlayerMigration.markSealed(OTHER_PLAYER);
        assertTrue(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        LoomPlayerMigration.releaseSourcePlayer(PLAYER);
        assertTrue(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        LoomPlayerMigration.releaseSourcePlayer(OTHER_PLAYER);
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
    }

    @Test
    void releasingTheSourceRestoresOrdinaryTickAndSaveEligibility() {
        LoomPlayerMigration.quiesce(PLAYER, REGION);
        LoomPlayerMigration.markSealed(PLAYER);
        assertEquals(REGION, LoomPlayerMigration.releaseSourcePlayer(PLAYER).orElseThrow());
        assertFalse(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        assertFalse(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertTrue(LoomPlayerMigration.releaseSourcePlayer(PLAYER).isEmpty());
        LoomPlayerMigration.quiesce(OTHER_PLAYER, REGION);
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(OTHER_PLAYER));
    }

    @Test
    void transferResumesDisconnectSchedulingWithoutUnsealingThePlayer() {
        LoomPlayerMigration.quiesce(PLAYER, REGION);
        assertThrows(IllegalStateException.class, () -> LoomPlayerMigration.resumeSourceTickForTransfer(PLAYER));
        LoomPlayerMigration.markSealed(PLAYER, "457ef83128fc4c9c8defa24b23324ad2");
        LoomPlayerMigration.markTargetReady(PLAYER);
        LoomPlayerMigration.markCommitted(PLAYER);
        LoomPlayerMigration.markTransferSent(PLAYER);
        LoomPlayerMigration.resumeSourceTickForTransfer(PLAYER);
        assertFalse(LoomPlayerMigration.isRegionQuiesced(REGION.world(), new RegionPos(100, 100)));
        assertTrue(LoomPlayerMigration.isPlayerQuiesced(PLAYER));
        assertTrue(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
        assertTrue(LoomPlayerMigration.shouldDropGameplayPacket(PLAYER,
                new ServerboundMovePlayerPacket.PosRot(1.0, 2.0, 3.0, 0.0f, 0.0f, true, false)));
        assertFalse(LoomPlayerMigration.shouldDropGameplayPacket(PLAYER, new ServerboundKeepAlivePacket(1L)));
        assertEquals(REGION, LoomPlayerMigration.releaseSourcePlayer(PLAYER).orElseThrow());
        assertFalse(LoomPlayerMigration.shouldSkipPlayerSave(PLAYER));
    }
}

/** Keeps this focused suite discoverable by the repository's *TestSuite scan. */
@Suite
@SelectClasses(LoomPlayerMigrationTest.class)
final class LoomPlayerMigrationTestSuite {
}
