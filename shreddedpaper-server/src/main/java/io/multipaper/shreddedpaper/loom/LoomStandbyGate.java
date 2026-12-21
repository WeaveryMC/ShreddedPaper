package io.multipaper.shreddedpaper.loom;

import com.mojang.logging.LogUtils;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Standby activation gate (t21 Option A prototype).
 *
 * <p>When {@code loom.standby-enabled} is true the server runs through Paperclip/JVM/Main early
 * initialization and then pauses at the start of {@link LoomWorldData#restoreBeforeWorldLoad}
 * (before level.dat/SavedData restore, level data/WorldStem read, MinecraftServer construction,
 * level loading, WorldStore restore or gameplay admission). While waiting, the gate performs no
 * authority/WorldStore RPC, no world-directory write and no tick/admission. An activation token
 * produced after placement/epoch authorization is validated and consumed atomically so the same
 * activation cannot be replayed. Invalid, stale or expired tokens are rejected and moved aside
 * without activating.</p>
 *
 * <p>The prototype uses a local token file (written atomically by the agent/coordinator test
 * harness). The token only gates the process; placement/lease authority is still enforced by the
 * existing acquire/ForceHandoff and restore paths after activation (a non-owner fails closed).</p>
 */
final class LoomStandbyGate {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int PROTOCOL_VERSION = 1;
    private static final Pattern NONCE = Pattern.compile("[0-9a-f]{32,64}");
    private static final long MAX_FUTURE_SKEW_MILLIS = 5_000L;
    private static final long MAX_TTL_MILLIS = 3_600_000L;

    private LoomStandbyGate() {
    }

    record Token(String nodeId, String ownerNodeId, String unit, long placementGeneration,
                 long expectedLeaseEpoch, String nonce, long issuedAtMillis, long ttlMillis) {
    }

    record Validation(boolean accepted, String reason, Token token) {
        static Validation reject(String reason) {
            return new Validation(false, reason, null);
        }

        static Validation accept(Token token) {
            return new Validation(true, null, token);
        }
    }

    /** Blocks until a valid activation token is consumed; never touches authority or world data. */
    static void awaitActivation(ShreddedPaperConfiguration.Loom config) {
        if (config == null || !config.standbyEnabled) {
            return;
        }
        final String nodeId = config.nodeId == null ? "" : config.nodeId;
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("loom.standby-enabled requires a non-empty loom.node-id");
        }
        if (config.standbyActivationFile == null || config.standbyActivationFile.isBlank()) {
            throw new IllegalArgumentException("loom.standby-enabled requires loom.standby-activation-file");
        }
        if (config.standbyPollMillis < 50 || config.standbyPollMillis > 5000) {
            throw new IllegalArgumentException("loom.standby-poll-millis must be 50..5000");
        }
        final Path tokenPath = Path.of(config.standbyActivationFile).toAbsolutePath();
        LOGGER.info("LOOM_STANDBY_WAITING node={} activation_file={} poll_ms={}", nodeId, tokenPath,
                config.standbyPollMillis);
        for (;;) {
            if (Files.exists(tokenPath)) {
                final String text;
                try {
                    text = Files.readString(tokenPath, StandardCharsets.UTF_8);
                } catch (IOException failure) {
                    LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason=read_error error={}", nodeId,
                            failure.toString());
                    sleep(config.standbyPollMillis);
                    continue;
                }
                final Validation validation = validateToken(text, nodeId, System.currentTimeMillis());
                if (validation.accepted()) {
                    final Token token = validation.token();
                    if (!consume(tokenPath, token)) {
                        sleep(config.standbyPollMillis);
                        continue;
                    }
                    LOGGER.info("LOOM_STANDBY_ACTIVATION_ACCEPTED node={} unit={} generation={} expected_lease_epoch={} nonce={}",
                            nodeId, token.unit(), token.placementGeneration(), token.expectedLeaseEpoch(), token.nonce());
                    LOGGER.info("LOOM_STANDBY_ACTIVATED node={}", nodeId);
                    return;
                }
                LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason={}", nodeId, validation.reason());
                moveAside(tokenPath, ".rejected-" + System.currentTimeMillis());
            }
            sleep(config.standbyPollMillis);
        }
    }

    private static boolean consume(Path tokenPath, Token token) {
        final Path consumed = tokenPath.resolveSibling(tokenPath.getFileName() + ".consumed-" + token.nonce());
        try {
            try {
                Files.move(tokenPath, consumed, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException unsupported) {
                Files.move(tokenPath, consumed);
            }
            return true;
        } catch (IOException failure) {
            LOGGER.warn("LOOM_STANDBY_ACTIVATION_REJECTED node={} reason=consume_failed nonce={} error={}",
                    token.nodeId(), token.nonce(), failure.toString());
            return false;
        }
    }

    private static void moveAside(Path tokenPath, String suffix) {
        try {
            Files.move(tokenPath, tokenPath.resolveSibling(tokenPath.getFileName() + suffix),
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ignored) {
            try {
                Files.deleteIfExists(tokenPath);
            } catch (IOException ignoredAgain) {
                // Leave the rejected file for the next poll; it is never consumed as valid.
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

    /** Pure token validation used by the gate and focused tests; performs no I/O. */
    static Validation validateToken(String text, String nodeId, long nowMillis) {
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
        if (!String.valueOf(PROTOCOL_VERSION).equals(fields.get("protocol_version"))) {
            return Validation.reject("protocol_version");
        }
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
        return Validation.accept(new Token(tokenNode, owner, unit, generation, expectedEpoch, nonce, issuedAt, ttl));
    }
}