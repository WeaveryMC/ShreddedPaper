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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Standby activation gate (t21 Option A prototype, hardening round).
 *
 * <p>When {@code loom.standby-enabled} is true the server runs through Paperclip/JVM/Main early
 * initialization and pauses at the start of {@link LoomWorldData#restoreBeforeWorldLoad}
 * (before level.dat/SavedData restore, level data/WorldStem read, MinecraftServer construction,
 * level loading, WorldStore restore, authority RPCs, and tick/gameplay admission). While waiting
 * the gate performs no authority/WorldStore RPC, no world-directory write and no tick/admission.
 * A local activation token produced after placement/epoch authorization is validated and
 * consumed atomically; consumed nonces are persisted beside the token so a standby restart within
 * the token TTL cannot replay the same token. Invalid/stale/expired/replayed tokens are rejected
 * and moved aside without activating.</p>
 *
 * <p>Prototype limits: the token is a local plaintext file (no coordinator signature) and
 * placement/epoch authority is still enforced by the restore/acquire/ForceHandoff path after
 * activation (stale placement_generation/expected_lease_epoch values are range-checked here and
 * enforced by the authority, not compared with coordinator metadata yet). A production gate must
 * receive the command through the authenticated agent/coordinator stream and bind it to the
 * coordinator placement revision.</p>
 */
final class LoomStandbyGate {
    private static final Logger LOGGER = LogUtils.getLogger();
    static final int PROTOCOL_VERSION = 1;
    private static final Pattern NONCE = Pattern.compile("[0-9a-f]{32,64}");
    private static final long MAX_FUTURE_SKEW_MILLIS = 5_000L;
    private static final long MAX_TTL_MILLIS = 3_600_000L;
    private static final AtomicBoolean READY = new AtomicBoolean();
    private static final AtomicBoolean FAILED = new AtomicBoolean();

    private LoomStandbyGate() {
    }

    record Gate(String nodeId, String unit, String activationFile, int pollMillis, long timeoutMillis,
                long waitLogIntervalMillis) {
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

    /** Marks the activated standby as past gameplay admission so the shutdown hook stays silent. */
    static void markReady() {
        READY.set(true);
    }

    /** Suppresses the post_main shutdown-hook failure line after a gate/Main restore failure was logged. */
    static void markFailed() {
        FAILED.set(true);
    }

    /** Builds and validates the gate from configuration, then blocks until activation. */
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
        final Path tokenPath = canonicalPath(Path.of(config.standbyActivationFile));
        if (worldRoot != null) {
            final Path worldDirectory = canonicalPath(worldRoot);
            if (tokenPath.startsWith(worldDirectory)) {
                throw new IllegalArgumentException("loom.standby-activation-file must be outside the world directory " + worldDirectory + ": " + tokenPath);
            }
        }
        return new Gate(nodeId, unit, tokenPath.toString(), config.standbyPollMillis,
                config.standbyWaitTimeoutMillis, config.standbyWaitLogIntervalMillis);
    }

    /** Blocks until a valid activation token is claimed; never touches authority or world data. */
    static void awaitActivation(Gate gate) {
        final Path tokenPath = Path.of(gate.activationFile());
        final Path usedFile = tokenPath.resolveSibling(tokenPath.getFileName() + ".used");
        final Set<String> usedNonces = readUsedNonces(usedFile);
        final long startedNanos = System.nanoTime();
        long nextLogNanos = startedNanos + gate.waitLogIntervalMillis() * 1_000_000L;
        LOGGER.info("LOOM_STANDBY_WAITING node={} unit={} activation_file={} poll_ms={} timeout_ms={}",
                gate.nodeId(), gate.unit(), tokenPath, gate.pollMillis(), gate.timeoutMillis());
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
                    Validation validation = validateToken(text, gate.nodeId(), gate.unit(), System.currentTimeMillis());
                    if (validation.accepted() && usedNonces.contains(validation.token().nonce())) {
                        validation = Validation.reject("replayed_nonce");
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
                        moveAside(claimed, tokenPath, ".consumed-" + token.nonce());
                        LOGGER.info("LOOM_STANDBY_ACTIVATION_ACCEPTED node={} unit={} generation={} expected_lease_epoch={} nonce={}",
                                gate.nodeId(), token.unit(), token.placementGeneration(), token.expectedLeaseEpoch(), token.nonce());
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

    /** Reads consumed nonces (first whitespace field of each line); an unreadable existing file fails closed. */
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

    /** Appends a consumed nonce and fsyncs the file (and parent directory) before activation proceeds. */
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
        final Path directory = usedFile.getParent();
        if (directory != null) {
            try (FileChannel handle = FileChannel.open(directory, StandardOpenOption.READ)) {
                handle.force(true);
            } catch (IOException | UnsupportedOperationException ignored) {
                // Directory fsync is best effort on filesystems that do not expose it.
            }
        }
        return true;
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
                    // Fall through to the normalized absolute path.
                }
            }
            return absolute;
        }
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
                // Leave the claimed file for operator inspection; it is never activated twice.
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
    static Validation validateToken(String text, String nodeId, String expectedUnit, long nowMillis) {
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
        return Validation.accept(new Token(tokenNode, owner, unit, generation, expectedEpoch, nonce, issuedAt, ttl));
    }
}