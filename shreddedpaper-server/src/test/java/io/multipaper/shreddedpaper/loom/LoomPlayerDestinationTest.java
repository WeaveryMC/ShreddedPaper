package io.multipaper.shreddedpaper.loom;

import net.minecraft.core.BlockPos;
import net.minecraft.core.GlobalPos;
import net.minecraft.core.UUIDUtil;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.DoubleTag;
import net.minecraft.nbt.FloatTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.StringTag;
import net.minecraft.world.entity.player.Abilities;
import net.minecraft.world.level.Level;
import net.minecraft.world.phys.Vec2;
import net.minecraft.world.phys.Vec3;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomPlayerDestinationTest {
    private static final UUID PLAYER_ID = UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7");
    private static final UUID SOURCE_WORLD_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final UUID TARGET_WORLD_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
    private static final String SOURCE_WORLD_NAME = "world";
    private static final String TARGET_WORLD_NAME = "region_104_100";
    private static final String TARGET_DIMENSION = "minecraft:overworld";

    private static final byte[] STATS = bytes("{\"stats\":{\"minecraft:custom\":{}}}");
    private static final byte[] ADVANCEMENTS = bytes("{\"minecraft:story/root\":{}}");

    private static final Set<String> REWRITTEN_FIELDS = Set.of(
            "Pos", "Rotation", "Dimension", "world", "WorldUUIDMost", "WorldUUIDLeast");
    private static final Set<String> DROPPED_FIELDS = Set.of(
            "respawn", "LastDeathLocation", "entered_nether_pos", "Paper.Origin", "Paper.OriginWorld");

    @BeforeAll
    static void bootstrap() {
        LoomWorldStoreTestSupport.bootstrapMinecraft();
    }

    @Test
    void rewritesEveryDestinationFieldAndPreservesTheRest() throws Exception {
        LoomPlayerSnapshot source = snapshot(sourcePlayerData());
        byte[] sourceBytes = source.playerData();
        CompoundTag before = LoomPlayerDestination.decodePlayerData(sourceBytes);

        LoomPlayerSnapshot mapped = LoomPlayerDestination.apply(source, target());
        CompoundTag after = LoomPlayerDestination.decodePlayerData(mapped.playerData());

        assertEquals(PLAYER_ID, mapped.playerId());
        assertArrayEquals(STATS, mapped.stats());
        assertArrayEquals(ADVANCEMENTS, mapped.advancements());

        Vec3 pos = after.read("Pos", Vec3.CODEC).orElseThrow();
        assertEquals(target().x(), pos.x(), 0.0);
        assertEquals(target().y(), pos.y(), 0.0);
        assertEquals(target().z(), pos.z(), 0.0);
        Vec2 rotation = after.read("Rotation", Vec2.CODEC).orElseThrow();
        assertEquals(target().yaw(), rotation.x, 0.0F);
        assertEquals(target().pitch(), rotation.y, 0.0F);
        assertEquals(TARGET_DIMENSION, after.getStringOr("Dimension", ""));
        assertEquals(TARGET_WORLD_NAME, after.getStringOr("world", ""));
        assertEquals(TARGET_WORLD_ID.getMostSignificantBits(), after.getLongOr("WorldUUIDMost", 0L));
        assertEquals(TARGET_WORLD_ID.getLeastSignificantBits(), after.getLongOr("WorldUUIDLeast", 0L));

        for (String field : DROPPED_FIELDS) {
            assertFalse(after.contains(field), "the source-world reference " + field + " must be cleared");
        }
        assertEquals(before.keySet().size() - DROPPED_FIELDS.size(), after.keySet().size());
        for (String field : before.keySet()) {
            if (REWRITTEN_FIELDS.contains(field) || DROPPED_FIELDS.contains(field)) {
                continue;
            }
            assertEquals(before.get(field), after.get(field), "field " + field + " must be preserved unchanged");
        }

        assertEquals(before.get("Inventory"), after.get("Inventory"));
        assertEquals(before.get("abilities"), after.get("abilities"));
        assertEquals(before.get("BukkitValues"), after.get("BukkitValues"));
        assertEquals(before.getIntOr("XpLevel", -1), after.getIntOr("XpLevel", -1));
        assertEquals(before.getFloatOr("Health", -1.0F), after.getFloatOr("Health", -1.0F), 0.0F);
        assertEquals(before.getIntOr("foodLevel", -1), after.getIntOr("foodLevel", -1));
        assertEquals(before.getIntOr("DataVersion", -1), after.getIntOr("DataVersion", -1));

        assertEquals(mapped, LoomPlayerSnapshot.decode(mapped.encode()));
        assertFalse(Arrays.equals(source.checksum(), mapped.checksum()));
    }

    @Test
    void sourceSnapshotIsNotMutatedByTheMapping() throws Exception {
        LoomPlayerSnapshot source = snapshot(sourcePlayerData());
        byte[] sourcePlayerData = source.playerData();
        byte[] sourceStats = source.stats();
        byte[] sourceAdvancements = source.advancements();
        byte[] sourceChecksum = source.checksum();
        LoomPlayerSnapshot decodedBefore = LoomPlayerSnapshot.decode(source.encode());

        LoomPlayerDestination.apply(source, target());

        assertArrayEquals(sourcePlayerData, source.playerData());
        assertArrayEquals(sourceStats, source.stats());
        assertArrayEquals(sourceAdvancements, source.advancements());
        assertArrayEquals(sourceChecksum, source.checksum());
        assertEquals(decodedBefore, source);
        assertEquals(decodedBefore, LoomPlayerSnapshot.decode(source.encode()));
    }

    @Test
    void mappingItsOwnResultAgainWithTheSameTargetIsSemanticallyIdempotent() throws Exception {
        LoomPlayerSnapshot mapped = LoomPlayerDestination.apply(snapshot(sourcePlayerData()), target());
        LoomPlayerSnapshot mappedAgain = LoomPlayerDestination.apply(mapped, target());
        // Compound tag entries are encoded in map iteration order, so applying the mapping to an
        // already-mapped snapshot may reorder the compound without changing any value. Idempotence is
        // therefore defined on the decoded NBT and the carried components, not on compressed bytes.
        assertEquals(LoomPlayerDestination.decodePlayerData(mapped.playerData()),
                LoomPlayerDestination.decodePlayerData(mappedAgain.playerData()));
        assertEquals(mapped.playerId(), mappedAgain.playerId());
        assertArrayEquals(mapped.stats(), mappedAgain.stats());
        assertArrayEquals(mapped.advancements(), mappedAgain.advancements());
        assertEquals(mappedAgain, LoomPlayerSnapshot.decode(mappedAgain.encode()));
    }

    @Test
    void keepsAbsentStatsAndAdvancementsExplicitlyAbsent() throws Exception {
        LoomPlayerSnapshot source = LoomPlayerSnapshot.of(PLAYER_ID, encode(sourcePlayerData()), null, null);
        LoomPlayerSnapshot mapped = LoomPlayerDestination.apply(source, target());

        assertNull(mapped.stats());
        assertNull(mapped.advancements());
        LoomPlayerSnapshot decoded = LoomPlayerSnapshot.decode(mapped.encode());
        assertNull(decoded.stats());
        assertNull(decoded.advancements());
        assertEquals(mapped, decoded);
    }

    @Test
    void rejectsRootVehicleInsteadOfDroppingOrCopyingTheEntity() {
        CompoundTag root = sourcePlayerData();
        CompoundTag rootVehicle = new CompoundTag();
        rootVehicle.store("Attach", UUIDUtil.CODEC, PLAYER_ID);
        CompoundTag entity = new CompoundTag();
        entity.putString("id", "minecraft:horse");
        rootVehicle.put("Entity", entity);
        root.put("RootVehicle", rootVehicle);

        LoomPlayerDestination.UnsupportedPlayerDataException failure = assertThrows(
                LoomPlayerDestination.UnsupportedPlayerDataException.class,
                () -> LoomPlayerDestination.apply(snapshot(root), target()));
        assertEquals("RootVehicle", failure.fieldName());
        assertTrue(failure.getMessage().contains("RootVehicle"), failure.getMessage());
        assertTrue(failure.getMessage().contains("cross-world"), failure.getMessage());
    }

    @Test
    void rejectsNonEmptyEnderPearlsButAcceptsAnEmptyList() throws Exception {
        CompoundTag withPearls = sourcePlayerData();
        ListTag pearls = new ListTag();
        CompoundTag pearl = new CompoundTag();
        pearl.putString("id", "minecraft:ender_pearl");
        pearl.putString("ender_pearl_dimension", "minecraft:overworld");
        pearls.add(pearl);
        withPearls.put("ender_pearls", pearls);

        LoomPlayerDestination.UnsupportedPlayerDataException failure = assertThrows(
                LoomPlayerDestination.UnsupportedPlayerDataException.class,
                () -> LoomPlayerDestination.apply(snapshot(withPearls), target()));
        assertEquals("ender_pearls", failure.fieldName());
        assertTrue(failure.getMessage().contains("ender_pearls"), failure.getMessage());

        CompoundTag emptyPearls = sourcePlayerData();
        ListTag empty = new ListTag();
        emptyPearls.put("ender_pearls", empty);
        LoomPlayerSnapshot mapped = LoomPlayerDestination.apply(snapshot(emptyPearls), target());
        CompoundTag after = LoomPlayerDestination.decodePlayerData(mapped.playerData());
        assertEquals(ListTag.class, after.get("ender_pearls").getClass());
        assertTrue(((ListTag) after.get("ender_pearls")).isEmpty());
    }

    @Test
    void rejectsMissingOrWronglyTypedStructureWithFieldSpecificErrors() throws Exception {
        assertInvalid(tag -> tag.remove("Pos"), "Pos");
        assertInvalid(tag -> tag.put("Pos", StringTag.valueOf("not-a-position")), "Pos");
        assertInvalid(tag -> tag.put("Pos", doubleList(1.0, 2.0)), "Pos");
        assertInvalid(tag -> {
            ListTag pos = new ListTag();
            pos.add(DoubleTag.valueOf(1.0));
            pos.add(FloatTag.valueOf(2.0F));
            pos.add(DoubleTag.valueOf(3.0));
            tag.put("Pos", pos);
        }, "Pos element 1");
        assertInvalid(tag -> tag.remove("Rotation"), "Rotation");
        assertInvalid(tag -> tag.put("Rotation", floatList(1.0F)), "Rotation");
        assertInvalid(tag -> {
            ListTag rotation = new ListTag();
            rotation.add(FloatTag.valueOf(1.0F));
            rotation.add(DoubleTag.valueOf(2.0));
            tag.put("Rotation", rotation);
        }, "Rotation element 1");
        assertInvalid(tag -> tag.remove("Dimension"), "Dimension");
        assertInvalid(tag -> tag.putString("Dimension", "Overworld!"), "Dimension");
        assertInvalid(tag -> tag.remove("WorldUUIDMost"), "WorldUUID");
        assertInvalid(tag -> {
            tag.putLong("WorldUUIDMost", 0L);
            tag.putLong("WorldUUIDLeast", 0L);
        }, "WorldUUID");
        assertInvalid(tag -> tag.put("world", StringTag.valueOf("")), "world");
        assertInvalid(tag -> tag.put("respawn", StringTag.valueOf("not-a-compound")), "respawn");
        assertInvalid(tag -> tag.remove("DataVersion"), "DataVersion");
        assertInvalid(tag -> tag.store("UUID", UUIDUtil.CODEC,
                UUID.fromString("3f2504e0-4f89-41d3-9a0c-0305e82c3301")), "does not match snapshot player");
        assertInvalid(tag -> tag.remove("UUID"), "UUID");
    }

    @Test
    void rejectsNonFiniteSourcePose() throws Exception {
        assertInvalid(tag -> tag.store("Pos", Vec3.CODEC, new Vec3(Double.NaN, 64.0, 0.0)), "not finite");
        assertInvalid(tag -> tag.store("Pos", Vec3.CODEC, new Vec3(0.0, Double.POSITIVE_INFINITY, 0.0)),
                "not finite");
        assertInvalid(tag -> tag.store("Rotation", Vec2.CODEC, new Vec2(Float.NaN, 0.0F)), "not finite");
    }

    @Test
    void targetWorldRejectsInvalidIdentityPoseAndRange() {
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(null, "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(new UUID(0L, 0L), "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, null, "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, " ", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "bad\u0000name", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "NoTADimension",
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", null,
                        0.0, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        Double.NaN, 64.0, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, Double.POSITIVE_INFINITY, 0.0, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, 64.0, Double.NEGATIVE_INFINITY, 0.0F, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, Float.NaN, 0.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, Float.POSITIVE_INFINITY));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, 91.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        0.0, 64.0, 0.0, 0.0F, -91.0F));
        assertThrows(IllegalArgumentException.class,
                () -> new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, "world", "minecraft:overworld",
                        Level.MAX_LEVEL_SIZE + 1.0, 64.0, 0.0, 0.0F, 0.0F));
    }

    @Test
    void rejectsNonNbtAndOversizedPlayerData() {
        IOException garbage = assertThrows(IOException.class,
                () -> LoomPlayerDestination.apply(
                        LoomPlayerSnapshot.of(PLAYER_ID, new byte[]{1, 2, 3, 4}, null, null), target()));
        assertTrue(garbage.getMessage().contains("gzip-compressed NBT"), garbage.getMessage());

        IOException empty = assertThrows(IOException.class, () -> LoomPlayerDestination.decodePlayerData(new byte[0]));
        assertTrue(empty.getMessage().contains("required"), empty.getMessage());

        byte[] oversized = new byte[LoomPlayerDestination.MAX_PLAYER_DATA_BYTES + 1];
        IOException oversizedFailure = assertThrows(IOException.class,
                () -> LoomPlayerDestination.decodePlayerData(oversized));
        assertTrue(oversizedFailure.getMessage().contains("16 MiB"), oversizedFailure.getMessage());
    }

    @Test
    void encodedPlayerDataIsBoundedByTheSixteenMiBSnapshotBudget() throws Exception {
        assertEquals(16 * 1024 * 1024, LoomPlayerDestination.MAX_PLAYER_DATA_BYTES);

        CompoundTag huge = new CompoundTag();
        byte[] random = new byte[LoomPlayerDestination.MAX_PLAYER_DATA_BYTES];
        new Random(42L).nextBytes(random);
        huge.putByteArray("Padding", random);
        IOException failure = assertThrows(IOException.class, () -> LoomPlayerDestination.encodePlayerData(huge));
        assertTrue(failure.getMessage().contains("16 MiB"), failure.getMessage());

        CompoundTag small = new CompoundTag();
        small.putString("Marker", "small");
        byte[] encoded = LoomPlayerDestination.encodePlayerData(small);
        assertTrue(encoded.length > 0 && encoded.length <= LoomPlayerDestination.MAX_PLAYER_DATA_BYTES);
        assertEquals(small, LoomPlayerDestination.decodePlayerData(encoded));
    }

    @Test
    void totalTransferBudgetCoversStatsAndAdvancementsNotJustPlayerData() {
        assertDoesNotThrow(() -> LoomPlayerDestination.requireEncodedSnapshotBudget(1024, 2048, 3072));
        IOException failure = assertThrows(IOException.class,
                () -> LoomPlayerDestination.requireEncodedSnapshotBudget(
                        LoomPlayerDestination.MAX_PLAYER_DATA_BYTES, 0, 0));
        assertTrue(failure.getMessage().contains("16 MiB"), failure.getMessage());
    }

    @Test
    void rejectsMappingWhoseResultCouldNotBeTransferredWithinTheTotalBudget() throws Exception {
        CompoundTag root = sourcePlayerData();
        byte[] playerPadding = new byte[9 * 1024 * 1024];
        new Random(7L).nextBytes(playerPadding);
        root.putByteArray("Padding", playerPadding);
        byte[] statsPadding = new byte[8 * 1024 * 1024];
        new Random(8L).nextBytes(statsPadding);
        LoomPlayerSnapshot source = LoomPlayerSnapshot.of(PLAYER_ID, encode(root), statsPadding, null);

        IOException failure = assertThrows(IOException.class,
                () -> LoomPlayerDestination.apply(source, target()));
        assertTrue(failure.getMessage().contains("16 MiB"), failure.getMessage());
        assertTrue(failure.getMessage().contains("session-authority"), failure.getMessage());
    }

    @Test
    void rewriteRemovesStaleRespawnRatherThanKeepingOrFabricatingIt() throws Exception {
        CompoundTag root = sourcePlayerData();
        assertTrue(root.contains("respawn"));
        LoomPlayerSnapshot mapped = LoomPlayerDestination.apply(snapshot(root), target());
        CompoundTag after = LoomPlayerDestination.decodePlayerData(mapped.playerData());
        assertFalse(after.contains("respawn"));
        assertFalse(after.contains("LastDeathLocation"));
        assertFalse(after.contains("entered_nether_pos"));
        assertFalse(after.contains("Paper.Origin"));
        assertFalse(after.contains("Paper.OriginWorld"));
    }

    @Test
    void sourceWorldReadsValidatedIdentityAndDimension() throws Exception {
        LoomPlayerDestination.SourceWorld world = LoomPlayerDestination.sourceWorld(snapshot(sourcePlayerData()));
        assertEquals(SOURCE_WORLD_ID, world.worldId());
        assertEquals(SOURCE_WORLD_NAME, world.bukkitWorldName());
        assertEquals("minecraft:overworld", world.dimensionId());

        CompoundTag noUuid = sourcePlayerData();
        noUuid.remove("WorldUUIDMost");
        assertThrows(IOException.class, () -> LoomPlayerDestination.sourceWorld(snapshot(noUuid)));
        CompoundTag badDimension = sourcePlayerData();
        badDimension.putString("Dimension", "bad dimension");
        assertThrows(IOException.class, () -> LoomPlayerDestination.sourceWorld(snapshot(badDimension)));
    }

    @Test
    void preservingPoseRemapsWorldIdentityAndKeepsPositionInventory() throws Exception {
        LoomPlayerSnapshot source = snapshot(sourcePlayerData());
        CompoundTag before = LoomPlayerDestination.decodePlayerData(source.playerData());
        LoomPlayerSnapshot mapped = LoomPlayerDestination.applyPreservingPose(source, TARGET_WORLD_ID,
                TARGET_WORLD_NAME, "minecraft:the_nether");
        CompoundTag after = LoomPlayerDestination.decodePlayerData(mapped.playerData());

        assertEquals(PLAYER_ID, mapped.playerId());
        assertArrayEquals(STATS, mapped.stats());
        assertArrayEquals(ADVANCEMENTS, mapped.advancements());
        assertEquals(before.read("Pos", Vec3.CODEC).orElseThrow(), after.read("Pos", Vec3.CODEC).orElseThrow());
        assertEquals(before.read("Rotation", Vec2.CODEC).orElseThrow(),
                after.read("Rotation", Vec2.CODEC).orElseThrow());
        assertEquals("minecraft:the_nether", after.getStringOr("Dimension", ""));
        assertEquals(TARGET_WORLD_NAME, after.getStringOr("world", ""));
        assertEquals(TARGET_WORLD_ID.getMostSignificantBits(), after.getLongOr("WorldUUIDMost", 0L));
        assertEquals(TARGET_WORLD_ID.getLeastSignificantBits(), after.getLongOr("WorldUUIDLeast", 0L));
        for (String field : DROPPED_FIELDS) {
            assertFalse(after.contains(field), "source-world reference " + field + " must be cleared");
        }
        assertEquals(before.get("Inventory"), after.get("Inventory"));
        assertEquals(before.get("EnderItems"), after.get("EnderItems"));
        assertEquals(before.getIntOr("XpLevel", -1), after.getIntOr("XpLevel", -1));
        assertEquals(before.getFloatOr("Health", -1.0F), after.getFloatOr("Health", -1.0F), 0.0F);
        assertEquals(before.getIntOr("DataVersion", -1), after.getIntOr("DataVersion", -1));
        assertEquals(mapped, LoomPlayerSnapshot.decode(mapped.encode()));
        assertFalse(Arrays.equals(source.checksum(), mapped.checksum()));
    }

    @Test
    void preservingPoseRejectsDangerousEntityReferences() {
        CompoundTag root = sourcePlayerData();
        CompoundTag rootVehicle = new CompoundTag();
        rootVehicle.store("Attach", UUIDUtil.CODEC, PLAYER_ID);
        CompoundTag entity = new CompoundTag();
        entity.putString("id", "minecraft:horse");
        rootVehicle.put("Entity", entity);
        root.put("RootVehicle", rootVehicle);
        assertThrows(LoomPlayerDestination.UnsupportedPlayerDataException.class,
                () -> LoomPlayerDestination.applyPreservingPose(snapshot(root), TARGET_WORLD_ID,
                        TARGET_WORLD_NAME, "minecraft:overworld"));

        CompoundTag pearlsRoot = sourcePlayerData();
        ListTag pearls = new ListTag();
        CompoundTag pearl = new CompoundTag();
        pearl.putString("id", "minecraft:ender_pearl");
        pearl.putString("ender_pearl_dimension", "minecraft:overworld");
        pearls.add(pearl);
        pearlsRoot.put("ender_pearls", pearls);
        assertThrows(LoomPlayerDestination.UnsupportedPlayerDataException.class,
                () -> LoomPlayerDestination.applyPreservingPose(snapshot(pearlsRoot), TARGET_WORLD_ID,
                        TARGET_WORLD_NAME, "minecraft:overworld"));
    }

    private static void assertInvalid(TagMutator mutator, String expectedMessage) throws Exception {
        CompoundTag root = sourcePlayerData();
        mutator.mutate(root);
        IOException failure = assertThrows(IOException.class,
                () -> LoomPlayerDestination.apply(snapshot(root), target()),
                "mutation should be rejected: " + expectedMessage);
        assertTrue(failure.getMessage().contains(expectedMessage),
                "expected message to contain '" + expectedMessage + "' but was: " + failure.getMessage());
    }

    private static LoomPlayerDestination.TargetWorld target() {
        return new LoomPlayerDestination.TargetWorld(TARGET_WORLD_ID, TARGET_WORLD_NAME, TARGET_DIMENSION,
                1664.5, 70.0, 1600.5, 45.0F, -10.0F);
    }

    private static LoomPlayerSnapshot snapshot(CompoundTag root) throws IOException {
        return LoomPlayerSnapshot.of(PLAYER_ID, encode(root), STATS, ADVANCEMENTS);
    }

    private static byte[] encode(CompoundTag root) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        NbtIo.writeCompressed(root, output);
        return output.toByteArray();
    }

    private static CompoundTag sourcePlayerData() {
        CompoundTag root = new CompoundTag();
        root.putInt("DataVersion", 4700);
        root.store("UUID", UUIDUtil.CODEC, PLAYER_ID);
        root.store("Pos", Vec3.CODEC, new Vec3(1600.5, 70.0, 1600.5));
        root.store("Rotation", Vec2.CODEC, new Vec2(12.0F, 34.0F));
        root.putString("Dimension", "minecraft:overworld");
        root.putString("world", SOURCE_WORLD_NAME);
        root.putLong("WorldUUIDMost", SOURCE_WORLD_ID.getMostSignificantBits());
        root.putLong("WorldUUIDLeast", SOURCE_WORLD_ID.getLeastSignificantBits());

        root.putFloat("Health", 17.5F);
        root.putInt("foodLevel", 19);
        root.putFloat("foodSaturationLevel", 3.5F);
        root.putFloat("foodExhaustionLevel", 0.25F);
        root.putInt("foodTickTimer", 7);
        root.putDouble("fall_distance", 1.25);
        root.putShort("Fire", (short) -20);
        root.putShort("Air", (short) 300);
        root.putBoolean("OnGround", true);
        root.putBoolean("Invulnerable", false);
        root.putInt("PortalCooldown", 0);
        root.putInt("Bukkit.updateLevel", 5);
        root.putInt("Spigot.ticksLived", 123456);
        root.putInt("XpLevel", 42);
        root.putFloat("XpP", 0.5F);
        root.putInt("XpTotal", 1234);
        root.putInt("XpSeed", 98765);
        root.putInt("Score", 3);
        root.putInt("SelectedItemSlot", 4);
        root.putShort("SleepTimer", (short) 0);

        root.store("abilities", Abilities.Packed.CODEC,
                new Abilities.Packed(false, true, true, false, true, 0.05F, 0.1F));
        root.put("Inventory", inventory());
        root.put("EnderItems", new ListTag());
        root.put("BukkitValues", bukkitValues());
        root.putString("Paper.SpawnReason", "DEFAULT");
        root.putBoolean("Paper.FromNetherPortal", true);
        root.putBoolean("Paper.FromMobSpawner", false);
        root.put("recipeBook", new CompoundTag());
        root.put("warden_spawn_tracker", new CompoundTag());
        root.put("ShoulderEntityLeft", new CompoundTag());
        root.put("ShoulderEntityRight", new CompoundTag());
        root.store("raid_omen_position", BlockPos.CODEC, new BlockPos(12, 66, 12));
        root.store("last_explosion_impact_pos", Vec3.CODEC, new Vec3(1.0, 2.0, 3.0));

        CompoundTag respawn = new CompoundTag();
        respawn.putString("dimension", "minecraft:overworld");
        respawn.putIntArray("pos", new int[]{10, 64, 10});
        respawn.putFloat("yaw", 0.0F);
        respawn.putFloat("pitch", 0.0F);
        respawn.putBoolean("forced", false);
        root.put("respawn", respawn);

        root.store("LastDeathLocation", GlobalPos.CODEC, GlobalPos.of(Level.OVERWORLD, new BlockPos(10, 64, 10)));
        root.store("entered_nether_pos", Vec3.CODEC, new Vec3(8.0, 64.0, 8.0));
        root.store("Paper.Origin", Vec3.CODEC, new Vec3(0.0, 64.0, 0.0));
        root.store("Paper.OriginWorld", UUIDUtil.CODEC, SOURCE_WORLD_ID);
        return root;
    }

    private static ListTag inventory() {
        ListTag inventory = new ListTag();
        CompoundTag pickaxe = new CompoundTag();
        pickaxe.putByte("Slot", (byte) 0);
        pickaxe.putString("id", "minecraft:diamond_pickaxe");
        pickaxe.putInt("count", 1);
        CompoundTag stone = new CompoundTag();
        stone.putByte("Slot", (byte) 1);
        stone.putString("id", "minecraft:stone");
        stone.putInt("count", 64);
        inventory.add(pickaxe);
        inventory.add(stone);
        return inventory;
    }

    private static CompoundTag bukkitValues() {
        CompoundTag values = new CompoundTag();
        values.putString("loom:test", "value");
        values.putInt("loom:count", 3);
        return values;
    }

    private static ListTag doubleList(double... values) {
        ListTag list = new ListTag();
        for (double value : values) {
            list.add(DoubleTag.valueOf(value));
        }
        return list;
    }

    private static ListTag floatList(float... values) {
        ListTag list = new ListTag();
        for (float value : values) {
            list.add(FloatTag.valueOf(value));
        }
        return list;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    private interface TagMutator {
        void mutate(CompoundTag tag) throws IOException;
    }
}

/**
 * The repository test task only scans {@code *TestSuite} class files, so this suite lives in the same
 * source file as {@link LoomPlayerDestinationTest} instead of editing a shared suite.
 */
@Suite
@SelectClasses(LoomPlayerDestinationTest.class)
final class LoomPlayerDestinationTestSuite {
}
