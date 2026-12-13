package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import io.multipaper.shreddedpaper.region.LevelChunkRegion;
import io.multipaper.shreddedpaper.region.RegionPos;
import mc.weavery.loom.region.Lease;
import mc.weavery.loom.region.RegionId;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.ServerPlayer;
import org.bukkit.Bukkit;
import org.bukkit.entity.Player;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.player.PlayerJoinEvent;
import org.bukkit.event.player.PlayerMoveEvent;
import org.bukkit.event.player.PlayerQuitEvent;
import org.bukkit.plugin.java.JavaPlugin;
import org.bukkit.craftbukkit.entity.CraftPlayer;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** Read-only gameplay observer for real Region membership and lease state. */
public final class LoomRegionMembershipPlugin extends JavaPlugin implements Listener {
    private final Map<UUID, ObservedCrossing> crossings = new ConcurrentHashMap<>();

    @Override
    public void onEnable() {
        Bukkit.getPluginManager().registerEvents(this, this);
        this.getLogger().info("LOOM_REGION_OBSERVER_READY");
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onJoin(PlayerJoinEvent event) {
        UUID playerId = event.getPlayer().getUniqueId();
        this.guard("join", "player=" + playerId, () -> {
            this.crossings.remove(playerId);
            RegionPos region = RegionPos.forLocation(event.getPlayer().getLocation());
            this.getLogger().info("LOOM_REGION_JOIN player=" + playerId + " region=" + coordinates(region));
        });
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onMove(PlayerMoveEvent event) {
        UUID playerId = event.getPlayer().getUniqueId();
        String context = "player=" + playerId;
        this.guard("move-schedule", context, () -> {
            if (!event.getFrom().getWorld().equals(event.getTo().getWorld())) {
                return;
            }
            RegionPos fromRegion = RegionPos.forLocation(event.getFrom());
            RegionPos toRegion = RegionPos.forLocation(event.getTo());
            if (fromRegion.equals(toRegion)) {
                return;
            }
            ServerLevel level = this.level(event.getPlayer());
            String moveContext = context + " from=" + coordinates(fromRegion) + " to=" + coordinates(toRegion);
            this.schedule("move", moveContext, () -> this.observeMove(level, playerId, fromRegion, toRegion));
        });
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onQuit(PlayerQuitEvent event) {
        UUID playerId = event.getPlayer().getUniqueId();
        this.guard("quit-schedule", "player=" + playerId, () -> {
            ObservedCrossing crossing = this.crossings.get(playerId);
            if (crossing == null) {
                this.error("quit-schedule", "player=" + playerId + " reason=crossing-not-observed", null);
                return;
            }
            ServerLevel level = this.level(event.getPlayer());
            String context = "player=" + playerId + " from=" + coordinates(crossing.source())
                    + " to=" + coordinates(crossing.destination());
            this.schedule("quit", context, () -> this.observeQuit(level, playerId, crossing));
        });
    }

    private void observeMove(ServerLevel level, UUID playerId, RegionPos fromRegion, RegionPos toRegion) {
        LevelChunkRegion from = level.getChunkSource().tickingRegions.get(fromRegion);
        LevelChunkRegion to = level.getChunkSource().tickingRegions.get(toRegion);
        String context = "player=" + playerId + " from=" + coordinates(fromRegion) + " to=" + coordinates(toRegion);
        this.crossings.put(playerId, new ObservedCrossing(fromRegion, toRegion));
        if (from == null || to == null) {
            this.error("move-membership", context + " reason=region-map-missing fromMissing=" + (from == null)
                    + " toMissing=" + (to == null), null);
        } else {
            int fromCount = countPlayer(from, playerId);
            int toCount = countPlayer(to, playerId);
            this.getLogger().info("LOOM_REGION_MEMBERSHIP " + context
                    + " fromCount=" + fromCount + " toCount=" + toCount);
            if (fromCount + toCount > 1) {
                this.error("move-membership", context + " reason=duplicate-player-membership fromCount=" + fromCount
                        + " toCount=" + toCount, null);
            } else if (fromCount != 0 || toCount != 1) {
                this.error("move-membership", context + " reason=invalid-post-migration-membership fromCount=" + fromCount
                        + " toCount=" + toCount, null);
            }
        }
        this.observeLeases(level, playerId, fromRegion, toRegion);
    }

    private void observeLeases(ServerLevel level, UUID playerId, RegionPos fromRegion, RegionPos toRegion) {
        String context = "player=" + playerId + " from=" + coordinates(fromRegion) + " to=" + coordinates(toRegion);
        LoomRegionRuntime runtime = LoomRegionRuntime.get();
        if (runtime == null) {
            this.error("move-lease", context + " reason=runtime-missing", null);
            return;
        }
        String worldName = WorldUtil.getWorldName(level);
        Map<RegionId, Lease> snapshot = runtime.leases().snapshot();
        Lease fromLease = snapshot.get(new RegionId(worldName, fromRegion.x, fromRegion.z));
        Lease toLease = snapshot.get(new RegionId(worldName, toRegion.x, toRegion.z));
        this.observeLease("from", playerId, fromRegion, fromLease);
        this.observeLease("to", playerId, toRegion, toLease);
        if (fromLease != null && toLease != null && !fromLease.owner().equals(toLease.owner())) {
            this.error("move-lease", context + " reason=lease-owner-mismatch fromOwner=" + fromLease.owner()
                    + " toOwner=" + toLease.owner(), null);
        }
    }

    private void observeLease(String side, UUID playerId, RegionPos region, Lease lease) {
        String context = "player=" + playerId + " side=" + side + " region=" + coordinates(region);
        if (lease == null) {
            this.error("move-lease", context + " reason=lease-missing", null);
            return;
        }
        this.getLogger().info("LOOM_REGION_LEASE region=" + coordinates(region) + " owner=" + lease.owner()
                + " epoch=" + lease.epoch() + " state=" + lease.state()
                + " expiresAtMs=" + lease.expiresAt().toEpochMilli());
        if (lease.state() != Lease.State.LEADER) {
            this.error("move-lease", context + " reason=lease-not-leader actualState=" + lease.state(), null);
        }
    }

    private void observeQuit(ServerLevel level, UUID playerId, ObservedCrossing crossing) {
        LevelChunkRegion source = level.getChunkSource().tickingRegions.get(crossing.source());
        LevelChunkRegion destination = level.getChunkSource().tickingRegions.get(crossing.destination());
        boolean sourceMissing = source == null;
        boolean destinationMissing = destination == null;
        int sourceCount = sourceMissing ? 0 : countPlayer(source, playerId);
        int destinationCount = destinationMissing ? 0 : countPlayer(destination, playerId);
        boolean sourcePresent = sourceCount != 0;
        boolean destinationPresent = destinationCount != 0;
        String context = "player=" + playerId + " region=" + coordinates(crossing.destination())
                + " present=" + destinationPresent + " regionMissing=" + destinationMissing
                + " sourceRegion=" + coordinates(crossing.source()) + " sourcePresent=" + sourcePresent
                + " sourceRegionMissing=" + sourceMissing;
        this.getLogger().info("LOOM_REGION_QUIT " + context);
        if (sourceCount > 1 || destinationCount > 1) {
            this.error("quit-membership", context + " reason=duplicate-player-membership sourceCount="
                    + sourceCount + " destinationCount=" + destinationCount, null);
        } else if (sourcePresent || destinationPresent) {
            this.error("quit-membership", context + " reason=player-present-after-quit", null);
        }
        this.crossings.remove(playerId, crossing);
    }

    private ServerLevel level(Player player) {
        return ((CraftPlayer) player).getHandle().level();
    }

    private static int countPlayer(LevelChunkRegion region, UUID playerId) {
        int count = 0;
        for (ServerPlayer player : region.getPlayers()) {
            if (playerId.equals(player.getUUID())) {
                count++;
            }
        }
        return count;
    }

    private void schedule(String operation, String context, Runnable task) {
        try {
            Bukkit.getScheduler().runTask(this, () -> this.guard(operation, context, task));
        } catch (Throwable throwable) {
            this.error(operation, context, throwable);
        }
    }

    private void guard(String operation, String context, Runnable task) {
        try {
            task.run();
        } catch (Throwable throwable) {
            this.error(operation, context, throwable);
        }
    }

    private void error(String operation, String context, Throwable throwable) {
        String detail = context;
        if (throwable != null) {
            String message = throwable.getMessage();
            detail += " error=" + throwable.getClass().getSimpleName()
                    + (message == null ? "" : ": " + message.replace('\n', ' ').replace('\r', ' '));
        }
        this.getLogger().severe("LOOM_REGION_ERROR operation=" + operation + " " + detail);
    }

    private static String coordinates(RegionPos region) {
        return region.x + "," + region.z;
    }

    private record ObservedCrossing(RegionPos source, RegionPos destination) {
    }
}
