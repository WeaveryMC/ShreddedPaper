package io.multipaper.shreddedpaper.loom;

import net.minecraft.core.UUIDUtil;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.DoubleTag;
import net.minecraft.nbt.FloatTag;
import net.minecraft.nbt.ListTag;
import net.minecraft.nbt.LongTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.Tag;
import net.minecraft.resources.Identifier;
import net.minecraft.world.level.Level;
import net.minecraft.world.phys.Vec2;
import net.minecraft.world.phys.Vec3;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Rewrites the player-data NBT of an immutable {@link LoomPlayerSnapshot} so that the snapshot
 * belongs to an explicitly supplied destination world instead of the world it was captured from.
 *
 * <p>Region ownership in Loom moves with a chunk region, and a player crossing from Region
 * {@code 100,100} to Region {@code 104,100} is re-parented to the {@code ServerLevel} that owns the
 * target region. That target level is not necessarily the level the player was last saved in: the
 * caller resolves it explicitly and passes the value object {@link TargetWorld}, so this mapping is
 * a pure function of the source snapshot plus the target identity. It does not touch a live
 * {@code ServerLevel}, a registry or any file, and it is deliberately testable without mocking
 * {@code ServerLevel}.</p>
 *
 * <h2>What is rewritten</h2>
 * <ul>
 *   <li>{@code Pos} becomes the target position, encoded exactly as vanilla {@code Vec3.CODEC}
 *       writes it (three doubles).</li>
 *   <li>{@code Rotation} becomes the target yaw and pitch, encoded exactly as vanilla
 *       {@code Vec2.CODEC} writes it (two floats).</li>
 *   <li>{@code Dimension} becomes the target dimension identifier, so the destination
 *       {@code ServerLevel} loads the player into the level that owns the target region.</li>
 *   <li>{@code world} (Paper's legacy Bukkit world name used by the spawn migration path) and
 *       {@code WorldUUIDMost} / {@code WorldUUIDLeast} (the canonical Bukkit world identity used by
 *       {@code PrepareSpawnTask}) all become the target world.</li>
 * </ul>
 *
 * <h2>What is preserved byte for byte</h2>
 * <p>Everything else in the player-data compound is retained unchanged: inventory and ender chest
 * contents, {@code Health}, {@code foodLevel}/{@code foodSaturationLevel}/{@code foodExhaustionLevel},
 * {@code abilities}, experience, score, cooldowns, Bukkit/Paper extra data, attributes, effects,
 * unforeseen future fields, and the {@code DataVersion} tag. The stats and advancements components of
 * the snapshot are carried over as the exact same byte arrays. {@code DataVersion} is intentionally
 * <b>not</b> bumped: this mapping only changes values that already exist in the source schema, so the
 * destination must run the same data-fixer chain the source would have run. The source snapshot is
 * never mutated.</p>
 *
 * <h2>Destination policies for source-world references</h2>
 * <p>A player-data compound contains references that only make sense inside the world that wrote
 * them. This first version {@linkplain #apply maps} them as follows.</p>
 * <ul>
 *   <li><b>Respawn point ({@code respawn}) is removed.</b> The destination node therefore applies its
 *       own default spawn behaviour for this player (respawn at the world spawn / the level default
 *       respawn data) instead of silently resurrecting the player at a bed or anchor that exists only
 *       in the source world. Keeping the source {@code respawn} compound would be a stale cross-world
 *       reference, and relocating it to the target region would fabricate a bed/anchor that may not
 *       exist, so removal is the documented policy rather than an implicit behaviour.</li>
 *   <li>{@code LastDeathLocation}, {@code entered_nether_pos}, {@code Paper.Origin} and
 *       {@code Paper.OriginWorld} are source-world positional/world back-references. They are cleared
 *       for the same reason: their coordinates and world UUID describe the source node, and the
 *       destination node re-establishes its own spawn origin and portal bookkeeping for the player.
 *       Clearing is explicit here and covered by tests; it is not a silent drop.</li>
 *   <li><b>Cross-world entity references are rejected.</b> {@code RootVehicle} (the player's root
 *       vehicle, saved with its own world-dependent entity NBT) and a non-empty {@code ender_pearls}
 *       list (each pearl stores {@code ender_pearl_dimension}) cannot be migrated by this value
 *       mapping. Instead of silently deleting or duplicating the entity state, {@link #apply} throws
 *       {@link UnsupportedPlayerDataException} naming the field. Migrating ridden entities or thrown
 *       pearls needs an explicit entity transfer protocol and is out of scope for the first version.
 *       An empty {@code ender_pearls} list carries no reference and is left untouched.</li>
 *   <li>{@code ShoulderEntityLeft}/{@code ShoulderEntityRight} are attached to the player itself and
 *       travel with it, so they are kept. Level-local values such as {@code raid_omen_position},
 *       {@code last_explosion_impact_pos} and {@code warden_spawn_tracker} are kept as well; they are
 *       interpreted in the destination level at the mapped position.</li>
 * </ul>
 *
 * <h2>Validation and limits</h2>
 * <p>The source player-data bytes must be a valid gzip-compressed NBT compound within the snapshot's
 * 16 MiB per-file budget and the 64 MiB uncompressed reader budget. The root must carry a positive
 * {@code DataVersion}, the snapshot's player UUID in {@code UUID}, three finite doubles in
 * {@code Pos}, two finite floats in {@code Rotation}, a parseable {@code Dimension} identifier and
 * both non-zero {@code WorldUUIDMost}/{@code WorldUUIDLeast} longs. Missing or wrongly typed
 * structure is rejected with an {@link IOException} that names the field. Target values are validated
 * by the {@link TargetWorld} constructor (non-zero UUID, non-blank world name, parseable dimension
 * identifier, finite and bounded coordinates, finite yaw, pitch inside {@code [-90, 90]}). The
 * rewritten player data is re-encoded as compressed NBT and must still fit the 16 MiB
 * per-file/session budget; it is never truncated. The result is read back once and the rewritten
 * fields are verified before it is returned, so a codec/encoding surprise cannot silently produce a
 * wrong destination snapshot.</p>
 *
 * <p>This class is a value mapper only. A successful call is not evidence of an end-to-end player
 * migration: the caller still has to restore {@link LoomPlayerSnapshot#restore} into the destination
 * files, admit the player on the destination node and complete the real transfer handshake.</p>
 */
public final class LoomPlayerDestination {
    /** The snapshot transfer budget also bounds one rewritten player-data file. */
    public static final int MAX_PLAYER_DATA_BYTES = LoomPlayerSnapshot.MAX_FILE_BYTES;
    /** Uncompressed NBT reader budget, matching the 16 MiB compressed budget's realistic expansion. */
    static final long MAX_UNCOMPRESSED_PLAYER_DATA_BYTES = 64L * 1024L * 1024L;

    private LoomPlayerDestination() {
    }

    /**
     * Explicit destination identity and pose, normally derived by the caller from the target
     * {@code ServerLevel} ({@code level.getWorld().getUID()}, {@code level.getWorld().getName()},
     * {@code level.dimension().identifier()}) and the target position of the player.
     */
    public record TargetWorld(
            UUID worldId,
            String bukkitWorldName,
            String dimensionId,
            double x,
            double y,
            double z,
            float yaw,
            float pitch
    ) {
        public TargetWorld {
            if (worldId == null) {
                throw new IllegalArgumentException("a target world UUID is required");
            }
            if (worldId.getMostSignificantBits() == 0L && worldId.getLeastSignificantBits() == 0L) {
                throw new IllegalArgumentException("the zero UUID cannot identify the target world");
            }
            bukkitWorldName = requireBukkitWorldName(bukkitWorldName);
            dimensionId = requireDimensionId(dimensionId);
            requireCoordinate("x", x);
            requireCoordinate("y", y);
            requireCoordinate("z", z);
            if (!Float.isFinite(yaw)) {
                throw new IllegalArgumentException("the target yaw must be finite");
            }
            if (!Float.isFinite(pitch)) {
                throw new IllegalArgumentException("the target pitch must be finite");
            }
            if (pitch < -90.0F || pitch > 90.0F) {
                throw new IllegalArgumentException("the target pitch must be within [-90, 90] degrees");
            }
        }
    }

    /**
     * The world identity and dimension embedded in a source player-data compound. Callers can use
     * this to resolve the destination level before rewriting; it is validated with the same rules
     * as {@link #apply}.
     */
    public record SourceWorld(UUID worldId, String bukkitWorldName, String dimensionId) {
    }

    /**
     * Reads the validated source world identity and dimension from {@code source}. Missing or
     * wrongly typed source structure fails before any destination lookup is attempted.
     */
    public static SourceWorld sourceWorld(LoomPlayerSnapshot source) throws IOException {
        Objects.requireNonNull(source, "source");
        CompoundTag root = decodePlayerData(source.playerData());
        validateSource(root, source.playerId());
        return new SourceWorld(
                new UUID(root.getLongOr("WorldUUIDMost", 0L), root.getLongOr("WorldUUIDLeast", 0L)),
                root.getStringOr("world", ""),
                root.getStringOr("Dimension", ""));
    }

    /**
     * Maps {@code source} onto the explicitly supplied destination world and pose and returns a new
     * immutable snapshot. The source snapshot is not modified; its stats and advancements byte arrays
     * are reused as-is and the player UUID already embedded in its player data must match
     * {@code source.playerId()}.
     *
     * @throws IllegalArgumentException if an argument is {@code null}
     * @throws UnsupportedPlayerDataException if the player data contains a cross-world entity
     *         reference this first version refuses to migrate
     * @throws IOException if the player data is not a valid bounded NBT compound, is missing or
     *         carries the wrong structure for a required field, or the rewritten payload would exceed
     *         the 16 MiB snapshot file budget
     */
    public static LoomPlayerSnapshot apply(LoomPlayerSnapshot source, TargetWorld target) throws IOException {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(target, "target");
        CompoundTag root = decodePlayerData(source.playerData());
        validateSource(root, source.playerId());
        requireNoUnsupportedReferences(root);
        return finishMapping(source, root, target);
    }

    /**
     * Maps the source world identity and dimension to the destination while preserving the player's
     * saved position and rotation. Replication restore uses this when the target node has a
     * different world UUID (or a different level instance) but the player must stay in the same
     * dimension and pose. Position, statistics, advancements and inventory are preserved; source
     * world back-references and cross-world entity references follow the same policies as
     * {@link #apply}.
     */
    public static LoomPlayerSnapshot applyPreservingPose(LoomPlayerSnapshot source, UUID targetWorldId,
                                                         String targetBukkitWorldName, String targetDimensionId)
            throws IOException {
        Objects.requireNonNull(source, "source");
        CompoundTag root = decodePlayerData(source.playerData());
        validateSource(root, source.playerId());
        requireNoUnsupportedReferences(root);
        Vec3 pos = root.read("Pos", Vec3.CODEC).orElseThrow(() ->
                new IOException("player data has no valid Pos tag; its position cannot be preserved"));
        Vec2 rotation = root.read("Rotation", Vec2.CODEC).orElseThrow(() ->
                new IOException("player data has no valid Rotation tag; its rotation cannot be preserved"));
        final TargetWorld target;
        try {
            target = new TargetWorld(targetWorldId, targetBukkitWorldName, targetDimensionId,
                    pos.x(), pos.y(), pos.z(), rotation.x, rotation.y);
        } catch (IllegalArgumentException failure) {
            throw new IOException("source player pose cannot be mapped to the target world: "
                    + failure.getMessage(), failure);
        }
        return finishMapping(source, root, target);
    }

    private static LoomPlayerSnapshot finishMapping(LoomPlayerSnapshot source, CompoundTag root, TargetWorld target)
            throws IOException {
        rewrite(root, target);
        byte[] playerData = encodePlayerData(root);
        verifyRewrite(playerData, target);
        byte[] stats = source.stats();
        byte[] advancements = source.advancements();
        requireEncodedSnapshotBudget(playerData.length,
                stats == null ? 0 : stats.length, advancements == null ? 0 : advancements.length);
        return LoomPlayerSnapshot.of(source.playerId(), playerData, stats, advancements);
    }

    /**
     * Decodes the compressed player-data NBT with the bounded reader. Package-visible so focused tests
     * can exercise the codec bounds without a live server.
     */
    static CompoundTag decodePlayerData(byte[] playerData) throws IOException {
        if (playerData == null || playerData.length == 0) {
            throw new IOException("player data bytes are required");
        }
        if (playerData.length > MAX_PLAYER_DATA_BYTES) {
            throw new IOException("player data is " + playerData.length + " bytes, over the "
                    + MAX_PLAYER_DATA_BYTES + "-byte (16 MiB) player-data budget");
        }
        try (ByteArrayInputStream input = new ByteArrayInputStream(playerData)) {
            return NbtIo.readCompressed(input, NbtAccounter.create(MAX_UNCOMPRESSED_PLAYER_DATA_BYTES));
        } catch (IOException exception) {
            throw new IOException("player data is not a valid gzip-compressed NBT compound: "
                    + exception.getMessage(), exception);
        } catch (RuntimeException exception) {
            throw new IOException("player data is not a valid gzip-compressed NBT compound", exception);
        }
    }

    /**
     * Encodes the rewritten player-data NBT and enforces the 16 MiB snapshot file budget. The payload is
     * never truncated or split. Package-visible so the limit itself is covered by focused tests.
     */
    static byte[] encodePlayerData(CompoundTag root) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        NbtIo.writeCompressed(root, output);
        byte[] encoded = output.toByteArray();
        if (encoded.length == 0) {
            throw new IOException("rewritten player data encoded to an empty payload");
        }
        if (encoded.length > MAX_PLAYER_DATA_BYTES) {
            throw new IOException("rewritten player data is " + encoded.length
                    + " bytes, over the " + MAX_PLAYER_DATA_BYTES + "-byte (16 MiB) player-data budget");
        }
        return encoded;
    }

    /**
     * Rejects a mapped result that could not be transferred even though each component file fits its
     * own budget: the session authority caps the complete encoded snapshot (header, UUID, every present
     * file and the checksum) at 16 MiB. Package-visible so the total budget is covered by focused tests.
     */
    static void requireEncodedSnapshotBudget(int playerDataLength, int statsLength, int advancementsLength)
            throws IOException {
        long encodedLength = 4 + 1 + 1 + 16 + 32;
        encodedLength += 4L + playerDataLength;
        if (statsLength > 0) {
            encodedLength += 4L + statsLength;
        }
        if (advancementsLength > 0) {
            encodedLength += 4L + advancementsLength;
        }
        if (encodedLength > LoomPlayerSnapshot.MAX_ENCODED_BYTES) {
            throw new IOException("mapped player snapshot needs " + encodedLength
                    + " encoded bytes including stats and advancements, over the "
                    + LoomPlayerSnapshot.MAX_ENCODED_BYTES + "-byte (16 MiB) total session-authority budget");
        }
    }

    private static void validateSource(CompoundTag root, UUID playerId) throws IOException {
        int dataVersion = root.getIntOr("DataVersion", -1);
        if (dataVersion <= 0) {
            throw new IOException("player data has no positive DataVersion tag; it cannot be mapped without"
                    + " preserving its schema version");
        }
        requireUuidTag(root, playerId);
        requirePosition(root);
        requireRotation(root);
        requireDimension(root);
        requireWorldUuid(root);
        requireOptionalNonBlankString(root, "world");
        requireOptionalCompound(root, "respawn");
        requireOptionalCompound(root, "LastDeathLocation");
        requireOptionalVec3(root, "entered_nether_pos");
        requireOptionalVec3(root, "Paper.Origin");
        requireOptionalUuid(root, "Paper.OriginWorld");
        requireEnderPearlsStructure(root);
    }

    private static void requireUuidTag(CompoundTag root, UUID playerId) throws IOException {
        Tag tag = root.get("UUID");
        if (tag == null) {
            throw new IOException("player data has no UUID tag; it cannot be identified as player " + playerId);
        }
        Optional<UUID> stored = root.read("UUID", UUIDUtil.CODEC);
        if (stored.isEmpty()) {
            throw new IOException("player data UUID tag is not a four-int UUID");
        }
        if (!playerId.equals(stored.get())) {
            throw new IOException("player data UUID " + stored.get() + " does not match snapshot player "
                    + playerId);
        }
    }

    private static void requirePosition(CompoundTag root) throws IOException {
        Tag tag = root.get("Pos");
        if (tag == null) {
            throw new IOException("player data has no Pos tag; a destination position cannot be mapped");
        }
        if (!(tag instanceof ListTag list) || list.size() != 3) {
            throw new IOException("player data Pos must be a list of exactly three doubles");
        }
        for (int index = 0; index < 3; index++) {
            if (!(list.get(index) instanceof DoubleTag)) {
                throw new IOException("player data Pos element " + index + " is not a double");
            }
            double value = ((DoubleTag) list.get(index)).value();
            if (!Double.isFinite(value)) {
                throw new IOException("player data Pos element " + index + " is not finite");
            }
        }
    }

    private static void requireRotation(CompoundTag root) throws IOException {
        Tag tag = root.get("Rotation");
        if (tag == null) {
            throw new IOException("player data has no Rotation tag; a destination rotation cannot be mapped");
        }
        if (!(tag instanceof ListTag list) || list.size() != 2) {
            throw new IOException("player data Rotation must be a list of exactly two floats");
        }
        for (int index = 0; index < 2; index++) {
            if (!(list.get(index) instanceof FloatTag)) {
                throw new IOException("player data Rotation element " + index + " is not a float");
            }
            float value = ((FloatTag) list.get(index)).value();
            if (!Float.isFinite(value)) {
                throw new IOException("player data Rotation element " + index + " is not finite");
            }
        }
    }

    private static void requireDimension(CompoundTag root) throws IOException {
        Tag tag = root.get("Dimension");
        if (tag == null || !tag.asString().isPresent()) {
            throw new IOException("player data has no string Dimension tag; the source level is unknown");
        }
        String dimensionId = tag.asString().get();
        if (Identifier.tryParse(dimensionId) == null) {
            throw new IOException("player data Dimension tag '" + dimensionId + "' is not a valid identifier");
        }
    }

    private static void requireWorldUuid(CompoundTag root) throws IOException {
        boolean mostPresent = root.get("WorldUUIDMost") instanceof LongTag;
        boolean leastPresent = root.get("WorldUUIDLeast") instanceof LongTag;
        if (!mostPresent || !leastPresent) {
            throw new IOException("player data has no WorldUUIDMost/WorldUUIDLeast pair; the source Bukkit"
                    + " world identity is unknown and must not be silently replaced");
        }
        long most = root.getLongOr("WorldUUIDMost", 0L);
        long least = root.getLongOr("WorldUUIDLeast", 0L);
        if (most == 0L && least == 0L) {
            throw new IOException("player data WorldUUIDMost/WorldUUIDLeast is the zero UUID");
        }
    }

    private static void requireOptionalNonBlankString(CompoundTag root, String name) throws IOException {
        Tag tag = root.get(name);
        if (tag == null) {
            return;
        }
        Optional<String> value = tag.asString();
        if (value.isEmpty()) {
            throw new IOException("player data " + name + " tag is not a string");
        }
        if (value.get().isBlank()) {
            throw new IOException("player data " + name + " tag is blank");
        }
    }

    private static void requireOptionalCompound(CompoundTag root, String name) throws IOException {
        Tag tag = root.get(name);
        if (tag != null && !(tag instanceof CompoundTag)) {
            throw new IOException("player data " + name + " tag is not a compound");
        }
    }

    private static void requireOptionalVec3(CompoundTag root, String name) throws IOException {
        Tag tag = root.get(name);
        if (tag == null) {
            return;
        }
        if (root.read(name, Vec3.CODEC).isEmpty()) {
            throw new IOException("player data " + name + " tag is not a three-double vector");
        }
    }

    private static void requireOptionalUuid(CompoundTag root, String name) throws IOException {
        Tag tag = root.get(name);
        if (tag == null) {
            return;
        }
        if (root.read(name, UUIDUtil.CODEC).isEmpty()) {
            throw new IOException("player data " + name + " tag is not a four-int UUID");
        }
    }

    private static void requireEnderPearlsStructure(CompoundTag root) throws IOException {
        Tag tag = root.get("ender_pearls");
        if (tag != null && !(tag instanceof ListTag)) {
            throw new IOException("player data ender_pearls tag is not a list");
        }
    }

    private static void requireNoUnsupportedReferences(CompoundTag root) throws UnsupportedPlayerDataException {
        if (root.contains("RootVehicle")) {
            throw new UnsupportedPlayerDataException("RootVehicle",
                    "the player's root vehicle is a cross-world entity reference; the first-version"
                            + " destination mapping refuses to migrate it instead of silently dropping"
                            + " or duplicating the entity state");
        }
        Tag pearls = root.get("ender_pearls");
        if (pearls instanceof ListTag list && !list.isEmpty()) {
            throw new UnsupportedPlayerDataException("ender_pearls",
                    "thrown ender pearls store their own ender_pearl_dimension and are cross-world"
                            + " entity references; the first-version destination mapping refuses to migrate"
                            + " them instead of silently dropping or duplicating the entity state");
        }
    }

    private static void rewrite(CompoundTag root, TargetWorld target) {
        root.store("Pos", Vec3.CODEC, new Vec3(target.x(), target.y(), target.z()));
        root.store("Rotation", Vec2.CODEC, new Vec2(target.yaw(), target.pitch()));
        root.putString("Dimension", target.dimensionId());
        root.putString("world", target.bukkitWorldName());
        root.putLong("WorldUUIDMost", target.worldId().getMostSignificantBits());
        root.putLong("WorldUUIDLeast", target.worldId().getLeastSignificantBits());
        root.remove("respawn");
        root.remove("LastDeathLocation");
        root.remove("entered_nether_pos");
        root.remove("Paper.Origin");
        root.remove("Paper.OriginWorld");
    }

    private static void verifyRewrite(byte[] playerData, TargetWorld target) throws IOException {
        CompoundTag root = decodePlayerData(playerData);
        Vec3 pos = root.read("Pos", Vec3.CODEC).orElseThrow(() ->
                new IOException("rewritten player data lost its Pos tag"));
        Vec2 rotation = root.read("Rotation", Vec2.CODEC).orElseThrow(() ->
                new IOException("rewritten player data lost its Rotation tag"));
        String dimension = root.getStringOr("Dimension", "");
        String world = root.getStringOr("world", "");
        boolean sameWorldUuid = root.getLongOr("WorldUUIDMost", 0L) == target.worldId().getMostSignificantBits()
                && root.getLongOr("WorldUUIDLeast", 0L) == target.worldId().getLeastSignificantBits();
        boolean noSourceReferences = !root.contains("respawn")
                && !root.contains("LastDeathLocation")
                && !root.contains("entered_nether_pos")
                && !root.contains("Paper.Origin")
                && !root.contains("Paper.OriginWorld");
        if (pos.x() != target.x() || pos.y() != target.y() || pos.z() != target.z()
                || rotation.x != target.yaw() || rotation.y != target.pitch()
                || !target.dimensionId().equals(dimension)
                || !target.bukkitWorldName().equals(world)
                || !sameWorldUuid
                || !noSourceReferences) {
            throw new IOException("rewritten player data failed its destination self-check; the snapshot"
                    + " was not returned because the mapping did not survive a codec round trip");
        }
    }

    private static String requireBukkitWorldName(String name) {
        if (name == null) {
            throw new IllegalArgumentException("a target Bukkit world name is required");
        }
        if (name.isBlank()) {
            throw new IllegalArgumentException("the target Bukkit world name must not be blank");
        }
        if (name.length() > 255) {
            throw new IllegalArgumentException("the target Bukkit world name is longer than 255 characters");
        }
        for (int index = 0; index < name.length(); index++) {
            if (Character.isISOControl(name.charAt(index))) {
                throw new IllegalArgumentException("the target Bukkit world name contains a control character");
            }
        }
        return name;
    }

    private static String requireDimensionId(String dimensionId) {
        if (dimensionId == null) {
            throw new IllegalArgumentException("a target dimension identifier is required");
        }
        if (Identifier.tryParse(dimensionId) == null) {
            throw new IllegalArgumentException("the target dimension identifier '" + dimensionId
                    + "' is not a valid resource location");
        }
        return dimensionId;
    }

    private static void requireCoordinate(String name, double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("the target " + name + " coordinate must be finite");
        }
        if (value < -Level.MAX_LEVEL_SIZE || value > Level.MAX_LEVEL_SIZE) {
            throw new IllegalArgumentException("the target " + name + " coordinate is outside the vanilla"
                    + " +/-" + Level.MAX_LEVEL_SIZE + " world limit");
        }
    }

    /**
     * Thrown when the source player data contains a cross-world entity reference the first-version
     * mapping refuses to migrate. The field name is reported so the caller can decide to abort the
     * migration or transfer the entity explicitly.
     */
    public static final class UnsupportedPlayerDataException extends IOException {
        private final String fieldName;

        UnsupportedPlayerDataException(String fieldName, String message) {
            super("unsupported cross-world reference in player data '" + fieldName + "': " + message);
            this.fieldName = fieldName;
        }

        /** The player-data NBT field that caused the rejection. */
        public String fieldName() {
            return this.fieldName;
        }
    }
}
