package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Standby activation gate (t21 Option A prototype + Phase 2b signed-token support).
 *
 * <p>When {@code loom.standby-enabled} is true the server pauses at the start of
 * {@link LoomWorldData#restoreBeforeWorldLoad}, before any level data, WorldStore, authority or
 * world write. A local activation token is claimed, validated, consumed exactly once and its
 * nonce persisted. Unsigned v1 tokens keep working for the prototype; signed v2 tokens bind
 * coordinator-signed placement_revision/coordinator_node_id/authority_epoch and are verified with
 * Ed25519 trust keys. For v2 tokens a persisted {@code <token>.state} enforces monotonic
 * placement_generation and authority_epoch so stale tokens cannot activate after a restart.
 */
final class LoomStandbyGate {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int PROTOCOL_VERSION = 1;
    static final int SIGNED_PROTOCOL_VERSION = 2;
    static final String SIGNED_DOMAIN = "loom-standby-activation-v2";
    private static final Pattern NONCE = Pattern.compile("[0-9a-f]{32,64}");
    private static final long MAX_FUTURE_SKEW_MILLIS = 5_000L;
    private static final long MAX_TTL_MILLIS = 3_600_000L;
    private static final byte[] ED25519_X509_PREFIX = {0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00};
    private static final AtomicBoolean READY = new AtomicBoolean();
    private static final AtomicBoolean FAILED = new AtomicBoolean();

    private LoomStandbyGate() {
    }

    record Gate(String nodeId, String unit, String activationFile, int pollMillis, long timeoutMillis,
                long waitLogIntervalMillis, Map<String, String> trustKeys, boolean requireSignature,
                String expectedCoordinatorId) {
    }

    record Token(String protocol, String nodeId, String ownerNodeId, String unit, long placementGeneration,
                 long expectedLeaseEpoch, String nonce, long issuedAtMillis, long ttlMillis, String keyId,
                 String placementRevision, String coordinatorNodeId, long authorityEpoch) {
    }

    record Validation(boolean accepted, String reason, Token token) {
        static Validation reject(String reason) {
            return new Validation(false, reason, null);
        }

        static Validation accept(Token token) {
            return new Validation(true, null, token);
        }
    }

    record StandbyState(boolean present, long generation, long epoch, String placementRevision,
                        String coordinatorNodeId, String nonce) {
    }

    static void markReady() {
        READY.set(true);
    }

    static void markFailed() {
        FAILED.set(true);
    }

    static void awaitActivation(ShreddedPaperConfiguration.Loom config, Path worldRoot) {
        if (config == null || !config.standbyEnabled) {
            return;
        }
        final Gate gate = gateFromConfig(config, worldRoot);
        awaitActivation(gate);
        READY.set(false);
        FAILED.set(false);
        final String nodeId = gate.nodeId();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (!READY.get() && !FAILED.get()) {
                LOGGER.error("LOOM_STANDBY_ACTIVATION_FAILED node={} stage=post_main exit_before_ready=true", nodeId);
            }
        }, "loom-standby-exit-check"));
    }

    static Gate gateFromConfig(ShreddedPaperConfiguration.Loom config, Path worldRoot) {
        final String nodeId = config.nodeId == null ? "" : config.nodeId;
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("loom.standby-enabled requires a non-empty loom.node-id");
        }
        final String unit = config.standbyUnit == null ? "" : config.standbyUnit.strip();
        if (unit.isBlank()) {
            throw new IllegalArgumentException("loom.standby-enabled requires a non-empty loom.standby-unit");
        }
        if (config.standbyActivationFile == null || config.standbyActivationFile.isBlank()) {
            throw new IllegalArgumentException("loom.standby-enabled requires loom.standby-activation-file");
        }
        if (config.standbyPollMillis < 50 || config.standbyPollMillis > 5000) {
            throw new IllegalArgumentException("loom.standby-poll-millis must be 50..5000");
        }
        if (config.standbyWaitTimeoutMillis < 0 || config.standbyWaitTimeoutMillis > 86_400_000) {
            throw new IllegalArgumentException("loom.standby-wait-timeout-millis must be 0..86400000");
        }
        if (config.standbyWaitLogIntervalMillis < 1000 || config.standbyWaitLogIntervalMillis > 3_600_000) {
            throw new IllegalArgumentException("loom.standby-wait-log-interval-millis must be 1000..3600000");
        }
        final Map<String, String> trustKeys = new LinkedHashMap<>();
        final Set<String> configuredKeys = config.standbyTrustKeys == null ? Set.of() : config.standbyTrustKeys;
        for (String entry : configuredKeys) {
            final String trimmed = entry == null ? "" : entry.strip();
            final int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq >= trimmed.length() - 1) {
                throw new IllegalArgumentException("loom.standby-trust-keys entries must be key_id=<base64 raw 32-byte Ed25519 public key>");
            }
            final String id = trimmed.substring(0, eq).strip();
            final String publicKey = trimmed.substring(eq + 1).strip();
            if (id.isEmpty() || decodeRawPublicKey(publicKey) == null) {
                throw new IllegalArgumentException("loom.standby-trust-keys entry has an empty id or an invalid Ed25519 public key: " + id);
            }
            if (trustKeys.put(id, publicKey) != null) {
                throw new IllegalArgumentException("duplicate loom.standby-trust-keys key id: " + id);
            }
        }
        final String coordinatorId = config.standbyCoordinatorId == null ? "" : config.standbyCoordinatorId.strip();
        final Path tokenPath = canonicalPath(Path.of(config.standbyActivationFile));
        if (worldRoot != null) {
            final Path worldDirectory = canonicalPath(worldRoot);
            if (tokenPath.startsWith(worldDirectory)) {
                throw new IllegalArgumentException("loom.standby-activation-file must be outside the world directory " + worldDirectory + ": " + tokenPath);
            }
        }
        return new Gate(nodeId, unit, tokenPath.toString(), config.standbyPollMillis,
                config.standbyWaitTimeoutMillis, config.standbyWaitLogIntervalMillis, trustKeys,
                config.standbyRequireSignature, coordinatorId);
    }

    static void awaitActivation(Gate gate) {
        final Path tokenPath = Path.of(gate.activationFile());
        final Path usedFile = tokenPath.resolveSibling(tokenPath.getFileName() + ".used");
        final Path stateFile = tokenPath.resolveSibling(tokenPath.getFileName() + ".state");
        final Set<String> usedNonces = readUsedNonces(usedFile);
        StandbyState state;
        try {
            state = readStandbyState(stateFile);
        } catch (IllegalStateException failure) {
            LOGGER.error("LOOM_STANDBY_STATE_READ_FAILED file={} error={}", stateFile, failure.toString());
            throw failure;
        }
        final long startedNanos = System.nanoTime();
        long nextLogNanos = startedNanos + gate.waitLogIntervalMillis() * 1_000_000L;
        LOGGER.info("LOOM_STANDBY_WAITING node={} unit={} activation_file={} poll_ms={} timeout_ms={} require_signature={}",
                gate.nodeId(), gate.unit(), tokenPath, gate.pollMillis(), gate.timeoutMillis(), gate.requireSignature());
        for (;;) {
            if (Files.exists(tokenPath)) {
                final Path claimed = tokenPath.resolveSibling(tokenPath.getFileName() + ".claim-" + UUID.randomUUID());
                if (claim(tokenPath, claimed)) {
                    final String text;
                    try {
                        text = Files.readString(claimed, StandardCharsets.UTF_8);
                    } catch (IOException failure) {
                        LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason=read_error error={}",
                                gate.nodeId(), failure.toString());
                        moveAside(claimed, tokenPath, ".rejected-" + System.currentTimeMillis());
                        sleep(gate.pollMillis());
                        continue;
                    }
                    Validation validation = validateToken(text, gate.nodeId(), gate.unit(), System.currentTimeMillis(),
                            gate.trustKeys(), gate.requireSignature(), gate.expectedCoordinatorId());
                    if (validation.accepted() && usedNonces.contains(validation.token().nonce())) {
                        validation = Validation.reject("replayed_nonce");
                    }
                    if (validation.accepted() && SIGNED_PROTOCOL_VERSION == Integer.parseInt(validation.token().protocol())) {
                        final String stateReason = standbyStateRejection(validation.token(), state);
                        if (stateReason != null) {
                            validation = Validation.reject(stateReason);
                        }
                    }
                    if (validation.accepted()) {
                        final Token token = validation.token();
                        if (!recordUsedNonce(usedFile, token)) {
                            LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason=nonce_persist_failed nonce={}",
                                    gate.nodeId(), token.nonce());
                            moveAside(claimed, tokenPath, ".rejected-" + System.currentTimeMillis());
                            sleep(gate.pollMillis());
                            continue;
                        }
                        usedNonces.add(token.nonce());
                        if (SIGNED_PROTOCOL_VERSION == Integer.parseInt(token.protocol())) {
                            if (!writeStandbyState(stateFile, token)) {
                                LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason=state_persist_failed nonce={}",
                                        gate.nodeId(), token.nonce());
                                moveAside(claimed, tokenPath, ".rejected-" + System.currentTimeMillis());
                                sleep(gate.pollMillis());
                                continue;
                            }
                            state = new StandbyState(true, token.placementGeneration(), token.authorityEpoch(),
                                    token.placementRevision(), token.coordinatorNodeId(), token.nonce());
                        }
                        moveAside(claimed, tokenPath, ".consumed-" + token.nonce());
                        LOGGER.info("LOOM_STANDBY_ACTIVATION_ACCEPTED node={} unit={} generation={} expected_lease_epoch={} nonce={} protocol={} key_id={}",
                                gate.nodeId(), token.unit(), token.placementGeneration(), token.expectedLeaseEpoch(), token.nonce(),
                                token.protocol(), token.keyId());
                        LOGGER.info("LOOM_STANDBY_ACTIVATED node={}", gate.nodeId());
                        return;
                    }
                    LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason={}", gate.nodeId(), validation.reason());
                    moveAside(claimed, tokenPath, ".rejected-" + System.currentTimeMillis());
                }
            }
            final long nowNanos = System.nanoTime();
            final long waitedMillis = (nowNanos - startedNanos) / 1_000_000L;
            if (gate.timeoutMillis() > 0L && waitedMillis >= gate.timeoutMillis()) {
                LOGGER.error("LOOM_STANDBY_TIMEOUT node={} unit={} waited_ms={}", gate.nodeId(), gate.unit(), waitedMillis);
                throw new IllegalStateException("standby activation timed out after " + waitedMillis + "ms");
            }
            if (nowNanos >= nextLogNanos) {
                LOGGER.info("LOOM_STANDBY_WAITING node={} unit={} waited_ms={}", gate.nodeId(), gate.unit(), waitedMillis);
                nextLogNanos = nowNanos + gate.waitLogIntervalMillis() * 1_000_000L;
            }
            sleep(gate.pollMillis());
        }
    }

    static String standbyStateRejection(Token token, StandbyState state) {
        if (state == null || !state.present()) {
            return null;
        }
        if (token.placementGeneration() <= state.generation()) {
            return "stale_generation";
        }
        if (token.authorityEpoch() < state.epoch()) {
            return "stale_epoch";
        }
        return null;
    }

    static StandbyState readStandbyState(Path stateFile) {
        if (!Files.exists(stateFile)) {
            return new StandbyState(false, 0L, 0L, "", "", "");
        }
        try {
            final Map<String, String> fields = parseFields(Files.readString(stateFile, StandardCharsets.UTF_8));
            final long generation = Long.parseLong(fields.getOrDefault("generation", ""));
            final long epoch = Long.parseLong(fields.getOrDefault("epoch", ""));
            if (generation < 0L || epoch < 0L) {
                throw new IllegalStateException("negative values");
            }
            return new StandbyState(true, generation, epoch, fields.getOrDefault("placement_revision", ""),
                    fields.getOrDefault("coordinator_node_id", ""), fields.getOrDefault("nonce", ""));
        } catch (IOException | RuntimeException failure) {
            throw new IllegalStateException("standby state is unreadable or invalid: " + stateFile, failure);
        }
    }

    static boolean writeStandbyState(Path stateFile, Token token) {
        final String content = "generation=" + token.placementGeneration() + "\nepoch=" + token.authorityEpoch()
                + "\nplacement_revision=" + token.placementRevision() + "\ncoordinator_node_id=" + token.coordinatorNodeId()
                + "\nnonce=" + token.nonce() + "\n";
        final Path temporary = stateFile.resolveSibling(stateFile.getFileName() + ".tmp");
        try {
            Files.writeString(temporary, content, StandardCharsets.UTF_8);
            try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            try {
                Files.move(temporary, stateFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException unsupported) {
                Files.move(temporary, stateFile, StandardCopyOption.REPLACE_EXISTING);
            }
            fsyncDirectory(stateFile.getParent());
            return true;
        } catch (IOException failure) {
            LOGGER.warn("LOOM_STANDBY_STATE_WRITE_FAILED file={} error={}", stateFile, failure.toString());
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
            }
            return false;
        }
    }

    private static void fsyncDirectory(Path directory) {
        if (directory == null) {
            return;
        }
        try (FileChannel handle = FileChannel.open(directory, StandardOpenOption.READ)) {
            handle.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
        }
    }

    private static Map<String, String> parseFields(String text) {
        final Map<String, String> fields = new LinkedHashMap<>();
        if (text != null) {
            for (String line : text.lines().toList()) {
                final String stripped = line.strip();
                if (stripped.isEmpty() || stripped.startsWith("#")) {
                    continue;
                }
                final int eq = stripped.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                fields.put(stripped.substring(0, eq).strip(), stripped.substring(eq + 1).strip());
            }
        }
        return fields;
    }

    static Validation validateToken(String text, String nodeId, String expectedUnit, long nowMillis) {
        return validateToken(text, nodeId, expectedUnit, nowMillis, Map.of(), false, "");
    }

    static Validation validateToken(String text, String nodeId, String expectedUnit, long nowMillis,
                                   Map<String, String> trustKeys, boolean requireSignature, String expectedCoordinatorId) {
        final Map<String, String> fields = parseFields(text);
        final String protocol = fields.getOrDefault("protocol_version", "");
        if (String.valueOf(PROTOCOL_VERSION).equals(protocol)) {
            if (requireSignature) {
                return Validation.reject("signature_required");
            }
            return validateCommon(fields, protocol, "", "", "", 0L, nodeId, expectedUnit, nowMillis);
        }
        if (!String.valueOf(SIGNED_PROTOCOL_VERSION).equals(protocol)) {
            return Validation.reject("protocol_version");
        }
        final String keyId = fields.getOrDefault("key_id", "");
        final String publicKey = trustKeys == null ? null : trustKeys.get(keyId);
        if (keyId.isBlank() || publicKey == null || publicKey.isBlank()) {
            return Validation.reject("signature_key_unknown");
        }
        final String coordinatorNodeId = fields.getOrDefault("coordinator_node_id", "");
        if (coordinatorNodeId.isBlank()) {
            return Validation.reject("coordinator_node_id");
        }
        if (expectedCoordinatorId != null && !expectedCoordinatorId.isBlank() && !expectedCoordinatorId.equals(coordinatorNodeId)) {
            return Validation.reject("coordinator_mismatch");
        }
        final String placementRevision = fields.getOrDefault("placement_revision", "");
        if (placementRevision.isBlank()) {
            return Validation.reject("placement_revision");
        }
        final long authorityEpoch;
        try {
            authorityEpoch = Long.parseLong(fields.getOrDefault("authority_epoch", ""));
        } catch (NumberFormatException failure) {
            return Validation.reject("authority_epoch");
        }
        if (authorityEpoch < 0L) {
            return Validation.reject("authority_epoch");
        }
        final String signature = fields.getOrDefault("signature", "");
        if (signature.isBlank() || !verifyEd25519(publicKey, canonicalSignedPayload(fields), signature)) {
            return Validation.reject("signature_invalid");
        }
        return validateCommon(fields, protocol, keyId, placementRevision, coordinatorNodeId, authorityEpoch,
                nodeId, expectedUnit, nowMillis);
    }

    private static String canonicalSignedPayload(Map<String, String> fields) {
        return SIGNED_DOMAIN + "\n"
                + "protocol_version=" + fields.getOrDefault("protocol_version", "") + "\n"
                + "node_id=" + fields.getOrDefault("node_id", "") + "\n"
                + "owner_node_id=" + fields.getOrDefault("owner_node_id", "") + "\n"
                + "unit=" + fields.getOrDefault("unit", "") + "\n"
                + "placement_generation=" + fields.getOrDefault("placement_generation", "") + "\n"
                + "expected_lease_epoch=" + fields.getOrDefault("expected_lease_epoch", "") + "\n"
                + "activation_nonce=" + fields.getOrDefault("activation_nonce", "") + "\n"
                + "issued_at_ms=" + fields.getOrDefault("issued_at_ms", "") + "\n"
                + "ttl_ms=" + fields.getOrDefault("ttl_ms", "") + "\n"
                + "coordinator_node_id=" + fields.getOrDefault("coordinator_node_id", "") + "\n"
                + "placement_revision=" + fields.getOrDefault("placement_revision", "") + "\n"
                + "authority_epoch=" + fields.getOrDefault("authority_epoch", "") + "\n";
    }

    private static Validation validateCommon(Map<String, String> fields, String protocol, String keyId,
                                             String placementRevision, String coordinatorNodeId, long authorityEpoch,
                                             String nodeId, String expectedUnit, long nowMillis) {
        final String tokenNode = fields.getOrDefault("node_id", "");
        final String owner = fields.getOrDefault("owner_node_id", "");
        if (nodeId == null || nodeId.isBlank() || !nodeId.equals(tokenNode)) {
            return Validation.reject("node_id_mismatch");
        }
        if (!nodeId.equals(owner)) {
            return Validation.reject("owner_mismatch");
        }
        final String unit = fields.getOrDefault("unit", "");
        if (unit.isBlank()) {
            return Validation.reject("unit");
        }
        if (expectedUnit == null || !expectedUnit.equals(unit)) {
            return Validation.reject("unit_mismatch");
        }
        final String nonce = fields.getOrDefault("activation_nonce", "");
        if (!NONCE.matcher(nonce).matches()) {
            return Validation.reject("nonce");
        }
        final long generation;
        final long expectedEpoch;
        final long issuedAt;
        final long ttl;
        try {
            generation = Long.parseLong(fields.getOrDefault("placement_generation", ""));
            expectedEpoch = Long.parseLong(fields.getOrDefault("expected_lease_epoch", ""));
            issuedAt = Long.parseLong(fields.getOrDefault("issued_at_ms", ""));
            ttl = Long.parseLong(fields.getOrDefault("ttl_ms", ""));
        } catch (NumberFormatException failure) {
            return Validation.reject("number");
        }
        if (generation < 1L) {
            return Validation.reject("placement_generation");
        }
        if (expectedEpoch < 0L) {
            return Validation.reject("expected_lease_epoch");
        }
        if (ttl <= 0L || ttl > MAX_TTL_MILLIS) {
            return Validation.reject("ttl");
        }
        if (issuedAt <= 0L) {
            return Validation.reject("issued_at_ms");
        }
        if (nowMillis + MAX_FUTURE_SKEW_MILLIS < issuedAt) {
            return Validation.reject("not_yet_valid");
        }
        if (nowMillis > issuedAt + ttl) {
            return Validation.reject("expired");
        }
        return Validation.accept(new Token(protocol, tokenNode, owner, unit, generation, expectedEpoch, nonce,
                issuedAt, ttl, keyId, placementRevision, coordinatorNodeId, authorityEpoch));
    }

    private static boolean verifyEd25519(String publicKeyBase64, String payload, String signatureHex) {
        final byte[] raw = decodeRawPublicKey(publicKeyBase64);
        if (raw == null) {
            return false;
        }
        try {
            final byte[] der = new byte[ED25519_X509_PREFIX.length + raw.length];
            System.arraycopy(ED25519_X509_PREFIX, 0, der, 0, ED25519_X509_PREFIX.length);
            System.arraycopy(raw, 0, der, ED25519_X509_PREFIX.length, raw.length);
            final PublicKey key = KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(der));
            final Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(key);
            verifier.update(payload.getBytes(StandardCharsets.UTF_8));
            return verifier.verify(HexFormat.of().parseHex(signatureHex));
        } catch (Exception failure) {
            return false;
        }
    }

    private static byte[] decodeRawPublicKey(String base64) {
        try {
            final byte[] raw = Base64.getDecoder().decode(base64.strip());
            return raw.length == 32 ? raw : null;
        } catch (RuntimeException failure) {
            return null;
        }
    }

    private static Path canonicalPath(Path path) {
        try {
            return path.toRealPath();
        } catch (IOException missing) {
            final Path absolute = path.toAbsolutePath().normalize();
            final Path parent = absolute.getParent();
            if (parent != null) {
                try {
                    return parent.toRealPath().resolve(absolute.getFileName());
                } catch (IOException ignored) {
                }
            }
            return absolute;
        }
    }

    static Set<String> readUsedNonces(Path usedFile) {
        final Set<String> used = new HashSet<>();
        if (!Files.exists(usedFile)) {
            return used;
        }
        try {
            for (String line : Files.readAllLines(usedFile, StandardCharsets.UTF_8)) {
                final String stripped = line.strip();
                if (!stripped.isEmpty()) {
                    used.add(stripped.split(" ")[0]);
                }
            }
        } catch (IOException failure) {
            LOGGER.error("LOOM_STANDBY_USED_NONCE_READ_FAILED file={} error={}", usedFile, failure.toString());
            throw new IllegalStateException("standby used-nonce file is unreadable; refusing activation: " + usedFile, failure);
        }
        return used;
    }

    static boolean recordUsedNonce(Path usedFile, Token token) {
        final String line = token.nonce() + " " + token.issuedAtMillis() + " " + System.currentTimeMillis() + "\n";
        try (FileChannel channel = FileChannel.open(usedFile, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            final ByteBuffer buffer = ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8));
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        } catch (IOException failure) {
            LOGGER.warn("LOOM_STANDBY_USED_NONCE_WRITE_FAILED file={} nonce={} error={}", usedFile, token.nonce(),
                    failure.toString());
            return false;
        }
        fsyncDirectory(usedFile.getParent());
        return true;
    }

    private static boolean claim(Path tokenPath, Path claimed) {
        try {
            try {
                Files.move(tokenPath, claimed, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException unsupported) {
                Files.move(tokenPath, claimed);
            }
            return true;
        } catch (IOException failure) {
            return false;
        }
    }

    private static void moveAside(Path claimed, Path tokenPath, String suffix) {
        try {
            Files.move(claimed, tokenPath.resolveSibling(tokenPath.getFileName() + suffix),
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ignored) {
            try {
                Files.deleteIfExists(claimed);
            } catch (IOException ignoredAgain) {
            }
        }
    }

    private static void sleep(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("standby activation interrupted", interrupted);
        }
    }
}
