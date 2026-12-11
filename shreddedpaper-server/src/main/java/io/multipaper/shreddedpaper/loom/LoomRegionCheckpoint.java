package io.multipaper.shreddedpaper.loom;

import ca.spottedleaf.moonrise.common.util.WorldUtil;
import com.mojang.logging.LogUtils;
import ca.spottedleaf.moonrise.patches.chunk_system.level.ChunkSystemServerLevel;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import io.multipaper.shreddedpaper.region.RegionPos;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.Tag;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.ChunkAccess;
import net.minecraft.world.level.chunk.LevelChunk;
import net.minecraft.world.level.chunk.storage.SerializableChunkData;
import org.slf4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/** Explicit checkpoint probe for a fully loaded Region; never a live-world migration. */
public final class LoomRegionCheckpoint {
    private static final Logger LOGGER = LogUtils.getLogger();
    private static final int FORMAT = 1;
    private static final long MAX_CHECKPOINT_BYTES = 256L * 1024L * 1024L;

    private LoomRegionCheckpoint() {
    }

    public static Capture capture(ServerLevel level, RegionPos region, long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        LoomWriteFence.require(level, region.getLowerChunkX(), region.getLowerChunkZ(), epoch);
        CompoundTag root = new CompoundTag();
        root.putInt("Format", FORMAT);
        root.putString("World", WorldUtil.getWorldName(level));
        root.putInt("RegionX", region.x);
        root.putInt("RegionZ", region.z);
        root.putInt("RegionShift", RegionPos.REGION_SHIFT);
        root.putLong("Epoch", epoch);
        CompoundTag chunks = new CompoundTag();
        int count = 0;
        for (int x = region.getLowerChunkX(); x <= region.getUpperChunkX(); x++) {
            for (int z = region.getLowerChunkZ(); z <= region.getUpperChunkZ(); z++) {
                ChunkAccess chunk = level.getChunkSource().getChunkAtIfCachedImmediately(x, z);
                if (!(chunk instanceof LevelChunk) || !chunk.canBeSerialized()) {
                    throw new IllegalStateException("Region contains an unloaded or unserializable chunk " + x + "," + z);
                }
                NewChunkHolder holder = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler()
                        .chunkHolderManager.getChunkHolder(x, z);
                if (holder == null || holder.getEntityChunk() == null || holder.getPoiChunk() == null) {
                    throw new IllegalStateException("Region chunk has not loaded entity and POI data " + x + "," + z);
                }
                CompoundTag entry = new CompoundTag();
                entry.put("Chunk", SerializableChunkData.copyOf(level, chunk).write());
                CompoundTag entities = holder.getEntityChunk().save();
                if (entities != null) {
                    entry.put("Entities", entities);
                }
                CompoundTag poi = holder.getPoiChunk().save();
                if (poi != null) {
                    entry.put("POI", poi);
                }
                chunks.put(Long.toString(ChunkPos.pack(x, z)), entry);
                count++;
            }
        }
        LoomWriteFence.require(level, region.getLowerChunkX(), region.getLowerChunkZ(), epoch);
        root.put("Chunks", chunks);
        root.putInt("ChunkCount", count);
        return new Capture(root, count);
    }

    public static void verifyRestored(ServerLevel level, RegionPos region, Capture expected) {
        verifyRestored(level, region, expected, null);
    }

    static void verifyRestored(ServerLevel level, RegionPos region, Capture expected, long deadlineNanos) {
        verifyRestored(level, region, expected, Long.valueOf(deadlineNanos));
    }

    private static void verifyRestored(ServerLevel level, RegionPos region, Capture expected, Long deadlineNanos) {
        CompoundTag chunks = expected.data().getCompound("Chunks").orElseThrow();
        for (String key : chunks.keySet()) {
            requireRemaining(deadlineNanos);
            long packed = Long.parseLong(key);
            int x = ChunkPos.getX(packed);
            int z = ChunkPos.getZ(packed);
            NewChunkHolder holder = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler()
                    .chunkHolderManager.getChunkHolder(x, z);
            if (holder == null || !(level.getChunkSource().getChunkAtIfCachedImmediately(x, z) instanceof LevelChunk chunk)) {
                throw new IllegalStateException("restored chunk is not loaded " + x + "," + z);
            }
            CompoundTag entry = chunks.getCompound(key).orElseThrow();
            CompoundTag actualData = SerializableChunkData.copyOf(level, chunk).write();
            CompoundTag expectedData = entry.getCompound("Chunk").orElseThrow();
            logLightDifference(x, z, expectedData, actualData);
            CompoundTag actualChunk = stableChunkNbt(actualData);
            CompoundTag expectedChunk = stableChunkNbt(expectedData);
            if (!actualChunk.equals(expectedChunk)) {
                LOGGER.warn("LOOM_CHECKPOINT_CHUNK_DIFFERENCE chunk={},{} difference={}", x, z,
                        firstDifference(expectedChunk, actualChunk, ""));
                throw new IllegalStateException("restored chunk NBT differs at " + x + "," + z);
            }
            CompoundTag actualEntities = holder.getEntityChunk() == null ? null : holder.getEntityChunk().save();
            if (!entityIdentities(actualEntities).equals(entityIdentities(entry.getCompound("Entities").orElse(null)))) {
                throw new IllegalStateException("restored entity identity set differs at " + x + "," + z);
            }
            CompoundTag actualPoi = ((ChunkSystemServerLevel) level).moonrise$getChunkTaskScheduler()
                    .chunkHolderManager.loadPoiChunk(x, z).save();
            if (!java.util.Objects.equals(actualPoi, entry.getCompound("POI").orElse(null))) {
                LOGGER.warn("LOOM_CHECKPOINT_POI_DIFFERENCE chunk={},{} difference={}", x, z,
                        firstDifference(entry.getCompound("POI").orElse(new CompoundTag()),
                                actualPoi == null ? new CompoundTag() : actualPoi, ""));
                throw new IllegalStateException("restored POI NBT differs at " + x + "," + z);
            }
            requireRemaining(deadlineNanos);
        }
    }

    private static void requireRemaining(Long deadlineNanos) {
        if (deadlineNanos != null && deadlineNanos - System.nanoTime() <= 0L) {
            throw new IllegalStateException("WorldStore startup restore deadline exceeded");
        }
    }

    /**
     * Strict startup comparison for persisted NBT. Unlike loaded-chunk verification, this retains
     * block entities and compares complete entity data. Only established time/light normalization
     * and the three proven cross-world/runtime metadata fields are ignored. No loader, fixture
     * mutator or storage writer is involved.
     */
    static void verifyPersisted(int chunkX, int chunkZ, CompoundTag expectedEntry,
                                CompoundTag actualChunk, CompoundTag actualEntities, CompoundTag actualPoi) {
        if (actualChunk == null) {
            throw new IllegalStateException("persisted chunk is missing at " + chunkX + "," + chunkZ);
        }
        CompoundTag expectedChunk = expectedEntry.getCompound("Chunk").orElseThrow();
        logLightDifference(chunkX, chunkZ, expectedChunk, actualChunk);
        CompoundTag stableExpected = stableChunkNbt(expectedChunk, true);
        CompoundTag stableActual = stableChunkNbt(actualChunk, true);
        if (!stableExpected.equals(stableActual)) {
            LOGGER.warn("LOOM_CHECKPOINT_CHUNK_DIFFERENCE chunk={},{} difference={}", chunkX, chunkZ,
                    firstDifference(stableExpected, stableActual, ""));
            throw new IllegalStateException("persisted chunk NBT differs at " + chunkX + "," + chunkZ);
        }
        CompoundTag expectedEntities = expectedEntry.getCompound("Entities").orElse(null);
        CompoundTag stableExpectedEntities = stableEntityChunkNbt(expectedEntities);
        CompoundTag stableActualEntities = stableEntityChunkNbt(actualEntities);
        if (!java.util.Objects.equals(stableExpectedEntities, stableActualEntities)) {
            LOGGER.warn("LOOM_CHECKPOINT_ENTITY_DIFFERENCE chunk={},{} difference={}", chunkX, chunkZ,
                    firstDifference(stableExpectedEntities == null ? new CompoundTag() : stableExpectedEntities,
                            stableActualEntities == null ? new CompoundTag() : stableActualEntities, ""));
            throw new IllegalStateException("persisted entity NBT differs at " + chunkX + "," + chunkZ);
        }
        CompoundTag expectedPoi = expectedEntry.getCompound("POI").orElse(null);
        if (!java.util.Objects.equals(expectedPoi, actualPoi)) {
            LOGGER.warn("LOOM_CHECKPOINT_POI_DIFFERENCE chunk={},{} difference={}", chunkX, chunkZ,
                    firstDifference(expectedPoi == null ? new CompoundTag() : expectedPoi,
                            actualPoi == null ? new CompoundTag() : actualPoi, ""));
            throw new IllegalStateException("persisted POI NBT differs at " + chunkX + "," + chunkZ);
        }
    }

    /**
     * Entity identity and gameplay state stay strict. Bukkit rewrites its world UUID on every save,
     * and Spigot's age advances during ordinary ticking; neither identifies snapshot content after
     * a cross-world restore. No other entity field is normalized.
     */
    private static CompoundTag stableEntityChunkNbt(CompoundTag entityChunk) {
        if (entityChunk == null) {
            return null;
        }
        CompoundTag stable = entityChunk.copy();
        ListTag normalizedEntities = new ListTag();
        for (Tag tag : stable.getListOrEmpty("Entities")) {
            if (!(tag instanceof CompoundTag entity)) {
                throw new IllegalStateException("invalid entity entry in persisted checkpoint verification");
            }
            normalizedEntities.add(normalizeEntityMetadata(entity));
        }
        stable.put("Entities", normalizedEntities);
        return stable;
    }

    private static CompoundTag normalizeEntityMetadata(CompoundTag entity) {
        CompoundTag normalized = entity.copy();
        normalized.remove("WorldUUIDLeast");
        normalized.remove("WorldUUIDMost");
        normalized.remove("Spigot.ticksLived");
        if (normalized.contains("attributes")) {
            normalized.put("attributes", normalizeAttributeList(normalized.getListOrEmpty("attributes")));
        }
        if (normalized.contains("Passengers")) {
            ListTag passengers = new ListTag();
            for (Tag tag : normalized.getListOrEmpty("Passengers")) {
                if (!(tag instanceof CompoundTag passenger)) {
                    throw new IllegalStateException("invalid passenger in persisted checkpoint verification");
                }
                passengers.add(normalizeEntityMetadata(passenger));
            }
            normalized.put("Passengers", passengers);
        }
        return normalized;
    }

    /** AttributeMap and permanent-modifier maps do not guarantee iteration order. */
    private static ListTag normalizeAttributeList(ListTag attributes) {
        List<CompoundTag> ordered = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        for (Tag tag : attributes) {
            if (!(tag instanceof CompoundTag attribute)) {
                throw new IllegalStateException("invalid attribute in persisted checkpoint verification");
            }
            String id = attribute.getStringOr("id", "");
            if (id.isEmpty() || !ids.add(id)) {
                throw new IllegalStateException("missing or duplicate attribute ID in persisted checkpoint verification");
            }
            CompoundTag copy = attribute.copy();
            if (copy.contains("modifiers")) {
                copy.put("modifiers", normalizeAttributeList(copy.getListOrEmpty("modifiers")));
            }
            ordered.add(copy);
        }
        ordered.sort(java.util.Comparator.comparing(attribute -> attribute.getStringOr("id", "")));
        ListTag result = new ListTag();
        ordered.forEach(result::add);
        return result;
    }

    private static String firstDifference(Tag expected, Tag actual, String path) {
        if (java.util.Objects.equals(expected, actual)) {
            return "none";
        }
        if (expected instanceof CompoundTag expectedCompound && actual instanceof CompoundTag actualCompound) {
            java.util.Set<String> keys = new java.util.TreeSet<>(expectedCompound.keySet());
            keys.addAll(actualCompound.keySet());
            for (String key : keys) {
                Tag expectedValue = expectedCompound.get(key);
                Tag actualValue = actualCompound.get(key);
                if (expectedValue == null || actualValue == null) {
                    return path + "/" + key + " presence differs";
                }
                String difference = firstDifference(expectedValue, actualValue, path + "/" + key);
                if (!difference.equals("none")) {
                    return difference;
                }
            }
        }
        if (expected instanceof ListTag expectedList && actual instanceof ListTag actualList) {
            if (expectedList.size() != actualList.size()) {
                return path + " list size " + expectedList.size() + " != " + actualList.size();
            }
            for (int i = 0; i < expectedList.size(); i++) {
                String difference = firstDifference(expectedList.get(i), actualList.get(i), path + "[" + i + "]");
                if (!difference.equals("none")) {
                    return difference;
                }
            }
        }
        String expectedText = expected.toString();
        String actualText = actual.toString();
        return path + " expected=" + expectedText.substring(0, Math.min(240, expectedText.length()))
                + " actual=" + actualText.substring(0, Math.min(240, actualText.length()));
    }

    private static java.util.Map<String, Integer> entityIdentities(CompoundTag root) {
        java.util.Map<String, Integer> identities = new java.util.HashMap<>();
        if (root == null) {
            return identities;
        }
        for (Tag tag : root.getListOrEmpty("Entities")) {
            if (!(tag instanceof CompoundTag entity)) {
                throw new IllegalStateException("invalid entity entry in checkpoint verification");
            }
            String identity = entity.getStringOr("id", "") + "@"
                    + java.util.Arrays.toString(entity.getIntArray("UUID").orElse(new int[0]));
            identities.merge(identity, 1, Integer::sum);
        }
        return identities;
    }

    private static CompoundTag stableChunkNbt(CompoundTag chunk) {
        return stableChunkNbt(chunk, false);
    }

    private static CompoundTag stableChunkNbt(CompoundTag chunk, boolean preserveBlockEntities) {
        CompoundTag stable = chunk.copy();
        stable.remove("LastUpdate");
        stable.remove("InhabitedTime");
        if (!preserveBlockEntities) {
            // Loaded block entities can update while ticking. The explicit fixture verifies its
            // chest separately; startup's persisted comparison deliberately keeps this list strict.
            stable.remove("block_entities");
        }
        stable.put("sections", stableSections(chunk.getListOrEmpty("sections")));
        return stable;
    }

    /**
     * Starlight corrects light caches against neighbors while chunks load. Those caches and
     * light-only sections are derived, not authoritative checkpoint content. Keep every
     * block/biome section and every non-light field, including Heightmaps, strictly comparable.
     */
    private static ListTag stableSections(ListTag sections) {
        java.util.List<CompoundTag> normalized = new java.util.ArrayList<>();
        java.util.Set<String> known = java.util.Set.of("Y", "block_states", "biomes", "BlockLight", "SkyLight", "starlight",
                "starlight.blocklight_state", "starlight.skylight_state");
        for (Tag tag : sections) {
            if (!(tag instanceof CompoundTag section)) {
                throw new IllegalStateException("invalid chunk section in checkpoint verification");
            }
            for (String key : section.keySet()) {
                if (!known.contains(key)) {
                    throw new IllegalStateException("unexpected chunk section field in checkpoint verification: " + key);
                }
            }
            validateLightArray(section, "BlockLight");
            validateLightArray(section, "SkyLight");
            CompoundTag stable = section.copy();
            stable.remove("BlockLight");
            stable.remove("SkyLight");
            for (String key : new String[]{"starlight.blocklight_state", "starlight.skylight_state"}) {
                if (stable.contains(key)) {
                    int state = stable.getIntOr(key, -1);
                    if (state < 0 || state > 3) {
                        throw new IllegalStateException("invalid starlight state in checkpoint verification: " + key + "=" + state);
                    }
                    stable.remove(key);
                }
            }
            CompoundTag starlight = stable.getCompound("starlight").orElse(null);
            if (starlight != null) {
                for (String key : starlight.keySet()) {
                    if (!key.equals("blocklight_state") && !key.equals("skylight_state")) {
                        throw new IllegalStateException("unexpected starlight state in checkpoint verification: " + key);
                    }
                    int state = starlight.getIntOr(key, -1);
                    if (state < 0 || state > 3) {
                        throw new IllegalStateException("invalid starlight state in checkpoint verification: " + key + "=" + state);
                    }
                }
                stable.remove("starlight");
            }
            if (stable.contains("block_states") || stable.contains("biomes")) {
                normalized.add(stable);
            }
        }
        normalized.sort(java.util.Comparator.comparingInt(section -> {
            if (!section.contains("Y")) {
                throw new IllegalStateException("chunk section is missing its Y coordinate");
            }
            return section.getIntOr("Y", Integer.MIN_VALUE);
        }));
        int previousY = Integer.MIN_VALUE;
        ListTag result = new ListTag();
        for (CompoundTag section : normalized) {
            int y = section.getIntOr("Y", Integer.MIN_VALUE);
            if (y == previousY) {
                throw new IllegalStateException("duplicate chunk section Y in checkpoint verification: " + y);
            }
            previousY = y;
            result.add(section);
        }
        return result;
    }

    private static void validateLightArray(CompoundTag section, String key) {
        byte[] values = section.getByteArray(key).orElse(null);
        if (values != null && values.length != 2048) {
            throw new IllegalStateException("invalid " + key + " length in checkpoint verification: " + values.length);
        }
    }

    private static void logLightDifference(int chunkX, int chunkZ, CompoundTag expected, CompoundTag actual) {
        java.util.Map<Integer, CompoundTag> expectedSections = sectionsByY(expected);
        java.util.Map<Integer, CompoundTag> actualSections = sectionsByY(actual);
        for (Map.Entry<Integer, CompoundTag> entry : expectedSections.entrySet()) {
            CompoundTag actualSection = actualSections.get(entry.getKey());
            if (actualSection == null) {
                continue;
            }
            for (String layer : new String[]{"BlockLight", "SkyLight"}) {
                byte[] before = entry.getValue().getByteArray(layer).orElse(null);
                byte[] after = actualSection.getByteArray(layer).orElse(null);
                if (!java.util.Arrays.equals(before, after)) {
                    LOGGER.info("LOOM_CHECKPOINT_LIGHT_RECOMPUTED chunk={},{} section={} layer={} expectedBytes={} actualBytes={}",
                            chunkX, chunkZ, entry.getKey(), layer, before == null ? 0 : before.length, after == null ? 0 : after.length);
                }
            }
        }
    }

    private static java.util.Map<Integer, CompoundTag> sectionsByY(CompoundTag chunk) {
        java.util.Map<Integer, CompoundTag> sections = new java.util.HashMap<>();
        for (Tag tag : chunk.getListOrEmpty("sections")) {
            if (tag instanceof CompoundTag section && section.contains("Y")) {
                if (sections.put(section.getIntOr("Y", Integer.MIN_VALUE), section) != null) {
                    throw new IllegalStateException("duplicate chunk section Y in light verification");
                }
            }
        }
        return sections;
    }

    public static Path write(Capture capture, Path directory) throws IOException {
        Files.createDirectories(directory);
        Path target = directory.resolve("checkpoint.nbt");
        Path temporary = Files.createTempFile(directory, ".checkpoint-", ".tmp");
        boolean written = false;
        try {
            NbtIo.writeCompressed(capture.data(), temporary);
            if (Files.size(temporary) > MAX_CHECKPOINT_BYTES) {
                throw new IOException("Loom Region checkpoint exceeds the size limit");
            }
            try (var channel = java.nio.channels.FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            written = true;
        } finally {
            if (!written) {
                Files.deleteIfExists(temporary);
            }
        }
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        return target;
    }

    public static byte[] encode(Capture capture) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        NbtIo.writeCompressed(capture.data(), output);
        if (output.size() > MAX_CHECKPOINT_BYTES) {
            throw new IOException("Loom Region checkpoint exceeds the size limit");
        }
        return output.toByteArray();
    }

    public static Capture read(byte[] payload) throws IOException {
        if (payload == null || payload.length == 0 || payload.length > MAX_CHECKPOINT_BYTES) {
            throw new IOException("Invalid checkpoint payload size");
        }
        return read(new ByteArrayInputStream(payload));
    }

    public static Capture read(Path path) throws IOException {
        try (InputStream input = Files.newInputStream(path)) {
            return read(input);
        }
    }

    private static Capture read(InputStream input) throws IOException {
        CompoundTag root = NbtIo.readCompressed(input, NbtAccounter.create(MAX_CHECKPOINT_BYTES));
        CompoundTag chunks = root.getCompound("Chunks").orElseThrow(() -> new IOException("Missing chunk map"));
        int regionShift = root.getIntOr("RegionShift", -1);
        int regionSize = regionShift >= 0 && regionShift <= 10 ? 1 << regionShift : 0;
        if (root.getIntOr("Format", -1) != FORMAT || root.getStringOr("World", "").isEmpty()
                || root.getLongOr("Epoch", 0) <= 0 || regionSize == 0
                || root.getIntOr("ChunkCount", -1) != regionSize * regionSize
                || chunks.size() != root.getIntOr("ChunkCount", -1)) {
            throw new IOException("Invalid Loom Region checkpoint");
        }
        int lowerX = root.getIntOr("RegionX", 0) * regionSize;
        int lowerZ = root.getIntOr("RegionZ", 0) * regionSize;
        for (String key : chunks.keySet()) {
            final long packed;
            try {
                packed = Long.parseLong(key);
            } catch (NumberFormatException exception) {
                throw new IOException("Invalid chunk key in Loom Region checkpoint", exception);
            }
            int chunkX = ChunkPos.getX(packed);
            int chunkZ = ChunkPos.getZ(packed);
            if (chunkX < lowerX || chunkX >= lowerX + regionSize || chunkZ < lowerZ || chunkZ >= lowerZ + regionSize) {
                throw new IOException("Chunk is outside the declared Region");
            }
            CompoundTag entry = chunks.getCompound(key).orElseThrow(() -> new IOException("Invalid chunk entry"));
            CompoundTag chunk = entry.getCompound("Chunk").orElseThrow(() -> new IOException("Missing chunk NBT"));
            if (chunk.getIntOr("xPos", Integer.MIN_VALUE) != chunkX
                    || chunk.getIntOr("zPos", Integer.MIN_VALUE) != chunkZ) {
                throw new IOException("Chunk NBT coordinates do not match its key");
            }
            if ((entry.contains("Entities") && !(entry.get("Entities") instanceof CompoundTag))
                    || (entry.contains("POI") && !(entry.get("POI") instanceof CompoundTag))) {
                throw new IOException("Invalid entity or POI NBT");
            }
        }
        String checksum = root.getStringOr("Checksum", "");
        if (checksum.isEmpty() || !MessageDigest.isEqual(checksum.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                checksum(root).getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
            throw new IOException("Loom Region checkpoint checksum mismatch");
        }
        return new Capture(root, root.getIntOr("ChunkCount", -1));
    }

    private static String checksum(CompoundTag root) {
        CompoundTag unsigned = root.copy();
        unsigned.remove("Checksum");
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            NbtIo.write((CompoundTag) canonical(unsigned), new DataOutputStream(bytes));
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (IOException | NoSuchAlgorithmException exception) {
            throw new IllegalStateException("cannot checksum Loom Region checkpoint", exception);
        }
    }

    private static Tag canonical(Tag tag) {
        if (tag instanceof CompoundTag compound) {
            Map<String, Tag> sorted = new TreeMap<>();
            for (Map.Entry<String, Tag> entry : compound.entrySet()) {
                sorted.put(entry.getKey(), canonical(entry.getValue()));
            }
            return new CompoundTag(sorted);
        }
        if (tag instanceof ListTag list) {
            ListTag sorted = new ListTag();
            for (Tag entry : list) {
                sorted.add(canonical(entry));
            }
            return sorted;
        }
        return tag.copy();
    }

    public record Capture(CompoundTag data, int chunks) {
        public Capture {
            data = data.copy();
            if (chunks <= 0 || data.getIntOr("ChunkCount", -1) != chunks
                    || data.getCompound("Chunks").map(CompoundTag::size).orElse(-1) != chunks) {
                throw new IllegalArgumentException("invalid checkpoint chunk count");
            }
            String expected = checksum(data);
            String actual = data.getStringOr("Checksum", "");
            if (actual.isEmpty()) {
                data.putString("Checksum", expected);
            } else if (!MessageDigest.isEqual(actual.getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                    expected.getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                throw new IllegalArgumentException("checkpoint checksum mismatch");
            }
        }

        public long epoch() {
            return data.getLongOr("Epoch", 0);
        }

        public String world() {
            return data.getStringOr("World", "");
        }

        @Override
        public CompoundTag data() {
            return data.copy();
        }
    }
}
