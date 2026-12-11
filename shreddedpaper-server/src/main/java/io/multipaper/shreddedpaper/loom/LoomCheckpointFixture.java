package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.core.BlockPos;
import net.minecraft.core.Direction;
import net.minecraft.core.registries.Registries;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.Tag;
import net.minecraft.network.chat.Component;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.entity.EntityTypes;
import net.minecraft.world.entity.ai.village.poi.PoiManager;
import net.minecraft.world.entity.ai.village.poi.PoiTypes;
import net.minecraft.world.entity.decoration.ArmorStand;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.item.Items;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.block.ChestBlock;
import net.minecraft.world.level.block.entity.ChestBlockEntity;
import net.minecraft.world.level.block.state.BlockState;
import net.minecraft.world.phys.AABB;

import java.util.Comparator;
import java.util.List;
import java.util.UUID;

/**
 * Deterministic, disposable-world fixture used only by the checkpoint probe.
 *
 * <p>Preparation is idempotent: it normalizes the chest and POI to one fixed state and keeps or
 * creates exactly one named ArmorStand. Repeated handoffs therefore reuse the same fixture entity
 * instead of accumulating duplicates, while unrelated entities are never touched.</p>
 */
public record LoomCheckpointFixture(RegionPos region, BlockPos chestPos, UUID entityId) {
    private static final String BEFORE = "loom-checkpoint-before";
    private static final String AFTER = "loom-checkpoint-after";
    private static final String ARMOR_STAND_ID = "minecraft:armor_stand";
    private static final double ENTITY_X_OFFSET = 0.5;
    private static final double ENTITY_Y_OFFSET = 1.0;
    private static final double ENTITY_Z_OFFSET = 0.5;

    public LoomCheckpointFixture {
        if (region == null || chestPos == null || entityId == null) {
            throw new IllegalArgumentException("checkpoint fixture fields are required");
        }
    }

    public static LoomCheckpointFixture prepare(ServerLevel level, RegionPos region) {
        BlockPos pos = chestPos(region);
        prepareChest(level, pos);
        preparePoi(level, pos);
        ArmorStand entity = prepareEntity(level, region, pos);
        return new LoomCheckpointFixture(region, pos, entity.getUUID());
    }

    public static LoomCheckpointFixture fromCapture(RegionPos region, LoomRegionCheckpoint.Capture capture) {
        BlockPos pos = chestPos(region);
        CompoundTag chunks = capture.data().getCompound("Chunks").orElseThrow();
        return new LoomCheckpointFixture(region, pos, findFixtureEntityId(chunks));
    }

    /**
     * Finds the single prepared fixture entity in a checkpoint's chunk map. A checkpoint with no
     * fixture entity, more than one, or one that is not a prepared ArmorStand is rejected.
     */
    static UUID findFixtureEntityId(CompoundTag chunks) {
        UUID fixtureId = null;
        String fixtureName = null;
        int matches = 0;
        for (String key : chunks.keySet()) {
            CompoundTag entry = chunks.getCompound(key).orElseThrow();
            for (Tag tag : entry.getCompound("Entities").orElse(new CompoundTag()).getListOrEmpty("Entities")) {
                if (!(tag instanceof CompoundTag entity)) {
                    throw new IllegalStateException("invalid entity entry in checkpoint fixture");
                }
                String name = entity.getStringOr("CustomName", "");
                if (!isFixtureName(name) || !ARMOR_STAND_ID.equals(entity.getStringOr("id", ""))) {
                    continue;
                }
                matches++;
                if (matches > 1) {
                    throw new IllegalStateException("checkpoint contains more than one named fixture entity");
                }
                int[] packed = entity.getIntArray("UUID")
                        .orElseThrow(() -> new IllegalStateException("fixture entity has no UUID"));
                if (packed.length != 4) {
                    throw new IllegalStateException("invalid fixture entity UUID");
                }
                fixtureId = new UUID(((long) packed[0] << 32) | (packed[1] & 0xffffffffL),
                        ((long) packed[2] << 32) | (packed[3] & 0xffffffffL));
                fixtureName = name;
            }
        }
        if (fixtureId == null) {
            throw new IllegalStateException("checkpoint does not contain the named fixture entity");
        }
        if (!BEFORE.equals(fixtureName)) {
            throw new IllegalStateException("checkpoint fixture entity is not in its prepared state");
        }
        return fixtureId;
    }

    public void mutate(ServerLevel level) {
        if (!level.setBlock(chestPos, Blocks.STONE.defaultBlockState(), 3)) {
            throw new IllegalStateException("cannot mutate checkpoint fixture block");
        }
        if (!(level.getEntity(entityId) instanceof ArmorStand entity)) {
            throw new IllegalStateException("checkpoint fixture entity disappeared before mutation");
        }
        entity.setCustomName(Component.literal(AFTER));
        level.getPoiManager().remove(chestPos);
        if (level.getPoiManager().existsAtPosition(PoiTypes.HOME, chestPos)) {
            throw new IllegalStateException("checkpoint fixture POI was not removed");
        }
    }

    public void verify(ServerLevel level) {
        if (!level.getBlockState(chestPos).equals(preparedChestState())
                || !(level.getBlockEntity(chestPos) instanceof ChestBlockEntity chest)
                || !hasPreparedContents(chest)) {
            throw new IllegalStateException("restored block or block entity does not match the checkpoint");
        }
        List<ArmorStand> fixtures = findFixtureEntities(level, region);
        if (fixtures.size() != 1) {
            throw new IllegalStateException("restored Region contains " + fixtures.size()
                    + " named fixture entities instead of exactly one");
        }
        ArmorStand entity = fixtures.get(0);
        if (!entity.getUUID().equals(entityId)
                || entity.getCustomName() == null || !BEFORE.equals(entity.getCustomName().getString())) {
            throw new IllegalStateException("restored named entity does not match the checkpoint");
        }
        if (!level.getPoiManager().existsAtPosition(PoiTypes.HOME, chestPos)) {
            throw new IllegalStateException("restored POI does not match the checkpoint");
        }
    }

    private static BlockPos chestPos(RegionPos region) {
        return new BlockPos(region.getLowerChunkX() * 16 + 1, 80, region.getLowerChunkZ() * 16 + 1);
    }

    private static BlockState preparedChestState() {
        return Blocks.CHEST.defaultBlockState().setValue(ChestBlock.FACING, Direction.NORTH);
    }

    private static void prepareChest(ServerLevel level, BlockPos pos) {
        BlockState expected = preparedChestState();
        if (!level.getBlockState(pos).equals(expected)) {
            // setBlock returns false for an unchanged state, so only call it when a change is needed.
            if (!level.setBlock(pos, expected, 3)) {
                throw new IllegalStateException("cannot place checkpoint fixture chest");
            }
        }
        if (!(level.getBlockEntity(pos) instanceof ChestBlockEntity chest)) {
            throw new IllegalStateException("checkpoint fixture chest has no block entity");
        }
        if (!hasPreparedContents(chest)) {
            chest.clearContent();
            chest.setItem(0, new ItemStack(Items.DIAMOND, 1));
        }
    }

    private static boolean hasPreparedContents(ChestBlockEntity chest) {
        int size = chest.getContainerSize();
        if (size == 0 || !chest.getItem(0).is(Items.DIAMOND) || chest.getItem(0).getCount() != 1) {
            return false;
        }
        for (int slot = 1; slot < size; slot++) {
            if (!chest.getItem(slot).isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private static void preparePoi(ServerLevel level, BlockPos pos) {
        PoiManager poiManager = level.getPoiManager();
        if (poiManager.exists(pos, type -> true)) {
            poiManager.remove(pos);
        }
        if (poiManager.add(pos, level.registryAccess().lookupOrThrow(Registries.POINT_OF_INTEREST_TYPE)
                .getOrThrow(PoiTypes.HOME)) == null) {
            throw new IllegalStateException("cannot add checkpoint fixture POI");
        }
    }

    private static ArmorStand prepareEntity(ServerLevel level, RegionPos region, BlockPos pos) {
        double x = pos.getX() + ENTITY_X_OFFSET;
        double y = pos.getY() + ENTITY_Y_OFFSET;
        double z = pos.getZ() + ENTITY_Z_OFFSET;
        List<ArmorStand> fixtures = findFixtureEntities(level, region);
        boolean create = fixtures.isEmpty();
        ArmorStand entity;
        if (create) {
            entity = new ArmorStand(EntityTypes.ARMOR_STAND, level);
        } else {
            // Deterministic order makes the retained identity independent of lookup iteration order.
            fixtures.sort(Comparator.comparingDouble((ArmorStand stand) -> stand.distanceToSqr(x, y, z))
                    .thenComparing(stand -> stand.getUUID().toString()));
            entity = fixtures.get(0);
            for (int i = 1; i < fixtures.size(); i++) {
                ArmorStand duplicate = fixtures.get(i);
                duplicate.discard();
                if (!duplicate.isRemoved()) {
                    throw new IllegalStateException("cannot remove duplicate checkpoint fixture entity");
                }
            }
        }
        // Reuse corrects any drift instead of spawning another fixture entity.
        entity.setPos(x, y, z);
        entity.setDeltaMovement(0.0, 0.0, 0.0);
        entity.setYRot(0.0F);
        entity.setXRot(0.0F);
        entity.setYHeadRot(0.0F);
        entity.setCustomName(Component.literal(BEFORE));
        entity.setCustomNameVisible(true);
        if (create && !level.addFreshEntity(entity)) {
            throw new IllegalStateException("cannot add checkpoint fixture entity");
        }
        return entity;
    }

    private static List<ArmorStand> findFixtureEntities(ServerLevel level, RegionPos region) {
        return level.getEntitiesOfClass(ArmorStand.class, regionBounds(level, region),
                entity -> isFixtureName(entity.getCustomName()));
    }

    private static AABB regionBounds(ServerLevel level, RegionPos region) {
        return new AABB(region.getLowerChunkX() * 16.0, level.getMinY(), region.getLowerChunkZ() * 16.0,
                (region.getUpperChunkX() + 1) * 16.0, level.getMaxY() + 1.0, (region.getUpperChunkZ() + 1) * 16.0);
    }

    private static boolean isFixtureName(Component name) {
        return name != null && isFixtureName(name.getString());
    }

    private static boolean isFixtureName(String name) {
        return BEFORE.equals(name) || AFTER.equals(name);
    }
}
