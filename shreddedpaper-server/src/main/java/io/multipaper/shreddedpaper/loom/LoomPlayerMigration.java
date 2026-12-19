package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.RegionId;
import org.slf4j.Logger;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.common.ServerboundKeepAlivePacket;
import net.minecraft.network.protocol.common.ServerboundPongPacket;
import net.minecraft.network.protocol.common.ServerboundClientInformationPacket;
import net.minecraft.network.protocol.cookie.ServerboundCookieResponsePacket;
import net.minecraft.network.protocol.game.ServerboundAcceptTeleportationPacket;
import net.minecraft.network.protocol.game.ServerboundClientTickEndPacket;
import net.minecraft.network.protocol.game.ServerboundPlayerLoadedPacket;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** JVM-local quiescence barrier used by the bounded player-session handoff. */
public final class LoomPlayerMigration {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final Map<UUID, LocalTransfer> TRANSFERS = new ConcurrentHashMap<>();
    private static final Map<RegionId, Set<UUID>> QUIESCED_REGIONS = new ConcurrentHashMap<>();

    private LoomPlayerMigration() {
    }

    /** Freezes one player and its current Region without revoking that Region's ordinary lease. */
    public static synchronized void quiesce(UUID playerId, RegionId sourceRegion) {
        Objects.requireNonNull(playerId, "playerId");
        Objects.requireNonNull(sourceRegion, "sourceRegion");
        if (TRANSFERS.containsKey(playerId)) {
            throw new IllegalStateException("player already has a migration barrier: " + playerId);
        }
        QUIESCED_REGIONS.computeIfAbsent(sourceRegion, ignored -> new HashSet<>()).add(playerId);
        TRANSFERS.put(playerId, new LocalTransfer(playerId, sourceRegion, State.SEALING, null));
    }

    public static boolean isRegionQuiesced(String world, RegionPos center) {
        Objects.requireNonNull(center, "center");
        Set<UUID> occupants = QUIESCED_REGIONS.get(new RegionId(world, center.x, center.z));
        if (occupants == null || occupants.isEmpty()) {
            return false;
        }
        // A queued capture must still run while another player is SEALING. Freeze the Region only
        // after every occupant has captured and sealed its player files.
        return occupants.stream().allMatch(playerId -> {
            LocalTransfer transfer = TRANSFERS.get(playerId);
            return transfer != null && transfer.state() != State.SEALING;
        });
    }

    public static boolean isPlayerQuiesced(UUID playerId) {
        return TRANSFERS.containsKey(playerId);
    }

    /** Keeps connection liveness packets flowing while rejecting gameplay mutations. */
    public static boolean shouldDropGameplayPacket(UUID playerId, Packet<?> packet) {
        Objects.requireNonNull(packet, "packet");
        if (!isPlayerQuiesced(playerId)) {
            return false;
        }
        return !(packet instanceof ServerboundKeepAlivePacket
                || packet instanceof ServerboundPongPacket
                || packet instanceof ServerboundCookieResponsePacket
                || packet instanceof ServerboundClientInformationPacket
                || packet instanceof ServerboundClientTickEndPacket
                || packet instanceof ServerboundAcceptTeleportationPacket
                || packet instanceof ServerboundPlayerLoadedPacket);
    }

    /** A pre-seal failure may still save normally; a sealed source must never write old state. */
    public static boolean shouldSkipPlayerSave(UUID playerId) {
        LocalTransfer transfer = TRANSFERS.get(playerId);
        return transfer != null && transfer.state() != State.SEALING;
    }

    public static void markSealed(UUID playerId) {
        transition(playerId, State.SEALING, State.SEALED);
    }

    /** Production path retains the transfer identity for the final source-release evidence. */
    public static synchronized void markSealed(UUID playerId, String transferId) {
        Objects.requireNonNull(transferId, "transferId");
        if (!transferId.matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("transferId must be 32 lowercase hex characters");
        }
        transition(playerId, State.SEALING, State.SEALED);
        LocalTransfer sealed = TRANSFERS.get(playerId);
        TRANSFERS.put(playerId, sealed.withTransferId(transferId));
    }

    public static void markTargetReady(UUID playerId) {
        transition(playerId, State.SEALED, State.TARGET_READY);
    }

    public static void markCommitted(UUID playerId) {
        transition(playerId, State.TARGET_READY, State.COMMITTED);
    }

    public static void markTransferSent(UUID playerId) {
        transition(playerId, State.COMMITTED, State.TRANSFER_SENT);
    }

    /**
     * Lets the source Region run disconnect cleanup after transfer was queued. The player remains
     * sealed: gameplay packets and all three player saves stay blocked until the actual removal.
     */
    public static synchronized void resumeSourceTickForTransfer(UUID playerId) {
        LocalTransfer current = TRANSFERS.get(playerId);
        if (current == null || current.state() != State.TRANSFER_SENT) {
            throw new IllegalStateException("source tick can resume only after transfer was sent: " + playerId);
        }
        unquiesce(playerId, current.sourceRegion());
    }

    static boolean isSealed(UUID playerId) {
        return hasState(playerId, State.SEALED);
    }

    static boolean isTargetReady(UUID playerId) {
        return hasState(playerId, State.TARGET_READY);
    }

    static boolean isTransferSent(UUID playerId) {
        return hasState(playerId, State.TRANSFER_SENT);
    }

    private static boolean hasState(UUID playerId, State state) {
        LocalTransfer transfer = TRANSFERS.get(playerId);
        return transfer != null && transfer.state() == state;
    }

    private static synchronized void transition(UUID playerId, State expected, State next) {
        LocalTransfer current = TRANSFERS.get(playerId);
        if (current == null || current.state() != expected) {
            throw new IllegalStateException("player migration transition " + expected + " -> " + next
                    + " is not available for " + playerId);
        }
        TRANSFERS.put(playerId, current.withState(next));
    }

    /** Releases only the local barrier after the source player left, or after a pre-seal abort. */
    public static synchronized Optional<RegionId> releaseSourcePlayer(UUID playerId) {
        LocalTransfer removed = TRANSFERS.remove(playerId);
        if (removed == null) {
            return Optional.empty();
        }
        unquiesce(playerId, removed.sourceRegion());
        if (removed.state() == State.TRANSFER_SENT && removed.transferId() != null) {
            LOGGER.info("LOOM_PLAYER_MIGRATION_SOURCE_RELEASED player={} transferId={} region={},{}",
                    playerId, removed.transferId(), removed.sourceRegion().x(), removed.sourceRegion().z());
        }
        return Optional.of(removed.sourceRegion());
    }

    private static synchronized void unquiesce(UUID playerId, RegionId sourceRegion) {
        Set<UUID> occupants = QUIESCED_REGIONS.get(sourceRegion);
        if (occupants != null) {
            occupants.remove(playerId);
            if (occupants.isEmpty()) {
                QUIESCED_REGIONS.remove(sourceRegion, occupants);
            }
        }
    }

    static void clearForTests() {
        TRANSFERS.clear();
        QUIESCED_REGIONS.clear();
    }

    private enum State {
        SEALING,
        SEALED,
        TARGET_READY,
        COMMITTED,
        TRANSFER_SENT
    }

    private record LocalTransfer(UUID playerId, RegionId sourceRegion, State state, String transferId) {
        LocalTransfer withState(State next) {
            return new LocalTransfer(this.playerId, this.sourceRegion, next, this.transferId);
        }

        LocalTransfer withTransferId(String next) {
            return new LocalTransfer(this.playerId, this.sourceRegion, this.state, next);
        }
    }
}
