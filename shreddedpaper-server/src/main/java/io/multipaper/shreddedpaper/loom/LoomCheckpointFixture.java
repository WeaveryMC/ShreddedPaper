package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.core.BlockPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.Tag;
import net.minecraft.core.Direction;
import net.minecraft.core.registries.Registries;
import net.minecraft.network.chat.Component;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.entity.EntityTypes;
import net.minecraft.world.entity.ai.village.poi.PoiTypes;
import net.minecraft.world.entity.decoration.ArmorStand;
import net.minecraft.world.item.ItemStack;
import net.minecraft.world.item.Items;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.block.ChestBlock;
import net.minecraft.world.level.block.entity.ChestBlockEntity;

import java.util.UUID;

/** Deterministic, disposable-world fixture used only by the checkpoint probe. */
public record LoomCheckpointFixture(BlockPos chestPos, UUID entityId) {
    private static final String BEFORE = "loom-checkpoint-before";
    private static final String AFTER = "loom-checkpoint-after";

    public static LoomCheckpointFixture prepare(ServerLevel level, RegionPos region) {
        BlockPos pos = new BlockPos(region.getLowerChunkX() * 16 + 1, 80, region.getLowerChunkZ() * 16 + 1);
        if (!level.setBlock(pos, Blocks.CHEST.defaultBlockState().setValue(ChestBlock.FACING, Direction.NORTH), 3)) {
            throw new IllegalStateException("cannot place checkpoint fixture chest");
        }
        if (!(level.getBlockEntity(pos) instanceof ChestBlockEntity chest)) {
            throw new IllegalStateException("checkpoint fixture chest has no block entity");
        }
        chest.setItem(0, new ItemStack(Items.DIAMOND, 1));
        ArmorStand entity = new ArmorStand(EntityTypes.ARMOR_STAND, level);
        entity.setPos(pos.getX() + 0.5, pos.getY() + 1.0, pos.getZ() + 0.5);
        entity.setCustomName(Component.literal(BEFORE));
        entity.setCustomNameVisible(true);
        if (!level.addFreshEntity(entity)) {
            throw new IllegalStateException("cannot add checkpoint fixture entity");
        }
        if (level.getPoiManager().add(pos, level.registryAccess().lookupOrThrow(Registries.POINT_OF_INTEREST_TYPE)
                .getOrThrow(PoiTypes.HOME)) == null) {
            throw new IllegalStateException("cannot add checkpoint fixture POI");
        }
        return new LoomCheckpointFixture(pos, entity.getUUID());
    }

    public static LoomCheckpointFixture fromCapture(RegionPos region, LoomRegionCheckpoint.Capture capture) {
        BlockPos pos = new BlockPos(region.getLowerChunkX() * 16 + 1, 80, region.getLowerChunkZ() * 16 + 1);
        CompoundTag chunks = capture.data().getCompound("Chunks").orElseThrow();
        for (String key : chunks.keySet()) {
            CompoundTag entry = chunks.getCompound(key).orElseThrow();
            for (Tag tag : entry.getCompound("Entities").orElse(new CompoundTag()).getListOrEmpty("Entities")) {
                if (!(tag instanceof CompoundTag entity) || !entity.getStringOr("CustomName", "").contains(BEFORE)) {
                    continue;
                }
                int[] packed = entity.getIntArray("UUID").orElseThrow(() -> new IllegalStateException("fixture entity has no UUID"));
                if (packed.length != 4) {
                    throw new IllegalStateException("invalid fixture entity UUID");
                }
                long most = ((long) packed[0] << 32) | (packed[1] & 0xffffffffL);
                long least = ((long) packed[2] << 32) | (packed[3] & 0xffffffffL);
                return new LoomCheckpointFixture(pos, new UUID(most, least));
            }
        }
        throw new IllegalStateException("checkpoint does not contain the named fixture entity");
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
        if (!level.getBlockState(chestPos).is(Blocks.CHEST)
                || !(level.getBlockEntity(chestPos) instanceof ChestBlockEntity chest)
                || !chest.getItem(0).is(Items.DIAMOND) || chest.getItem(0).getCount() != 1) {
            throw new IllegalStateException("restored block or block entity does not match the checkpoint");
        }
        if (!(level.getEntity(entityId) instanceof ArmorStand entity)
                || entity.getCustomName() == null || !BEFORE.equals(entity.getCustomName().getString())) {
            throw new IllegalStateException("restored named entity does not match the checkpoint");
        }
        if (!level.getPoiManager().existsAtPosition(PoiTypes.HOME, chestPos)) {
            throw new IllegalStateException("restored POI does not match the checkpoint");
        }
    }
}
