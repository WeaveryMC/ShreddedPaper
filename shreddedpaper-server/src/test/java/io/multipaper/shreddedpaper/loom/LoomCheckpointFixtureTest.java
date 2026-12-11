package io.multipaper.shreddedpaper.loom;

import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomCheckpointFixtureTest {
    private static final String BEFORE = "loom-checkpoint-before";
    private static final String AFTER = "loom-checkpoint-after";

    @Test
    void findsExactlyOnePreparedFixture() {
        UUID id = UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7");
        CompoundTag chunks = chunks(entity(BEFORE, "minecraft:armor_stand", id));
        assertEquals(id, LoomCheckpointFixture.findFixtureEntityId(chunks));
    }

    @Test
    void ignoresUnrelatedEntitiesAroundTheFixture() {
        UUID id = UUID.fromString("00000000-0000-0000-0000-000000000001");
        CompoundTag chunks = chunks(
                entity("player-decoration", "minecraft:armor_stand", UUID.randomUUID()),
                entity("loom-checkpoint-before-extra", "minecraft:armor_stand", UUID.randomUUID()),
                entity(BEFORE, "minecraft:pig", UUID.randomUUID()),
                entity(BEFORE, "minecraft:armor_stand", id));
        assertEquals(id, LoomCheckpointFixture.findFixtureEntityId(chunks));
    }

    @Test
    void rejectsDuplicateFixtureEntities() {
        CompoundTag chunks = chunks(
                entity(BEFORE, "minecraft:armor_stand", UUID.randomUUID()),
                entity(BEFORE, "minecraft:armor_stand", UUID.randomUUID()));
        IllegalStateException exception = assertThrows(IllegalStateException.class,
                () -> LoomCheckpointFixture.findFixtureEntityId(chunks));
        assertTrue(exception.getMessage().contains("more than one"));
    }

    @Test
    void rejectsMissingAndMutatedFixtures() {
        CompoundTag missing = chunks(entity("player-decoration", "minecraft:armor_stand", UUID.randomUUID()));
        IllegalStateException missingException = assertThrows(IllegalStateException.class,
                () -> LoomCheckpointFixture.findFixtureEntityId(missing));
        assertTrue(missingException.getMessage().contains("does not contain"));

        CompoundTag mutated = chunks(entity(AFTER, "minecraft:armor_stand", UUID.randomUUID()));
        IllegalStateException mutatedException = assertThrows(IllegalStateException.class,
                () -> LoomCheckpointFixture.findFixtureEntityId(mutated));
        assertTrue(mutatedException.getMessage().contains("not in its prepared state"));
    }

    private static CompoundTag chunks(CompoundTag... entities) {
        ListTag list = new ListTag();
        for (CompoundTag entity : entities) {
            list.add(entity);
        }
        CompoundTag entityChunk = new CompoundTag();
        entityChunk.put("Entities", list);
        CompoundTag chunkEntry = new CompoundTag();
        chunkEntry.put("Entities", entityChunk);
        CompoundTag chunks = new CompoundTag();
        chunks.put("0", chunkEntry);
        return chunks;
    }

    private static CompoundTag entity(String name, String type, UUID uuid) {
        CompoundTag entity = new CompoundTag();
        entity.putString("id", type);
        entity.putString("CustomName", name);
        long most = uuid.getMostSignificantBits();
        long least = uuid.getLeastSignificantBits();
        entity.putIntArray("UUID", new int[]{
                (int) (most >>> 32), (int) most,
                (int) (least >>> 32), (int) least});
        return entity;
    }
}
