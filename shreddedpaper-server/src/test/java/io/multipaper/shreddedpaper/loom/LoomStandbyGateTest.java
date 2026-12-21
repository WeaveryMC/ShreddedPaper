package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomStandbyGateTest {
    private static final String NODE = "node-b";
    private static final String UNIT = "main-region";
    private static final String NONCE = "0123456789abcdef0123456789abcdef";
    private static final long NOW = 1_800_000_000_000L;

    private static String tokenAt(long issuedAt) {
        return String.join("\n",
                "protocol_version=1",
                "node_id=node-b",
                "owner_node_id=node-b",
                "unit=main-region",
                "placement_generation=3",
                "expected_lease_epoch=2",
                "activation_nonce=" + NONCE,
                "issued_at_ms=" + issuedAt,
                "ttl_ms=30000");
    }

    private static String token() {
        return tokenAt(NOW);
    }

    private static String with(String key, String value) {
        final StringBuilder out = new StringBuilder();
        for (String line : token().split("\n")) {
            if (line.startsWith(key + "=")) {
                out.append(key).append('=').append(value);
            } else {
                out.append(line);
            }
            out.append('\n');
        }
        return out.toString();
    }

    private static LoomStandbyGate.Gate gate(Path directory, int poll, long timeout, long logInterval) {
        return new LoomStandbyGate.Gate(NODE, UNIT, directory.resolve("standby.activation").toString(),
                poll, timeout, logInterval);
    }

    private static void writeAtomic(Path path, String content) throws Exception {
        final Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
        Files.writeString(temporary, content, StandardCharsets.UTF_8);
        Files.move(temporary, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private static void waitForFile(Path directory, String prefix) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (;;) {
            try (var stream = Files.list(directory)) {
                if (stream.anyMatch(path -> path.getFileName().toString().contains(prefix))) {
                    return;
                }
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for file prefix " + prefix);
            }
            Thread.sleep(25);
        }
    }

    @Test
    void acceptsValidTokenBoundToNodeAndUnit() {
        final LoomStandbyGate.Validation validation = LoomStandbyGate.validateToken(token(), NODE, UNIT, NOW + 1_000L);
        assertTrue(validation.accepted(), validation.reason());
        assertEquals(UNIT, validation.token().unit());
        assertEquals(3L, validation.token().placementGeneration());
        assertEquals(2L, validation.token().expectedLeaseEpoch());
        assertEquals("node-b", validation.token().nodeId());
    }

    @Test
    void acceptsAtTtlBoundaryAndRejectsOneMillisecondAfter() {
        assertTrue(LoomStandbyGate.validateToken(token(), NODE, UNIT, NOW + 30_000L).accepted());
        assertEquals("expired", LoomStandbyGate.validateToken(token(), NODE, UNIT, NOW + 30_001L).reason());
    }

    @Test
    void rejectsWrongNodeOwnerOrUnit() {
        assertEquals("node_id_mismatch", LoomStandbyGate.validateToken(with("node_id", "node-a"), NODE, UNIT, NOW).reason());
        assertEquals("owner_mismatch", LoomStandbyGate.validateToken(with("owner_node_id", "node-a"), NODE, UNIT, NOW).reason());
        assertEquals("unit_mismatch", LoomStandbyGate.validateToken(token(), NODE, "other-unit", NOW).reason());
    }

    @Test
    void rejectsExpiredAndNotYetValidTokens() {
        assertEquals("expired", LoomStandbyGate.validateToken(token(), NODE, UNIT, NOW + 60_000L).reason());
        assertEquals("not_yet_valid",
                LoomStandbyGate.validateToken(with("issued_at_ms", Long.toString(NOW + 60_000L)), NODE, UNIT, NOW).reason());
    }

    @Test
    void rejectsBadProtocolNonceGenerationAndTtl() {
        assertEquals("protocol_version", LoomStandbyGate.validateToken(with("protocol_version", "2"), NODE, UNIT, NOW).reason());
        assertEquals("nonce", LoomStandbyGate.validateToken(with("activation_nonce", "short"), NODE, UNIT, NOW).reason());
        assertEquals("placement_generation",
                LoomStandbyGate.validateToken(with("placement_generation", "0"), NODE, UNIT, NOW).reason());
        assertEquals("ttl", LoomStandbyGate.validateToken(with("ttl_ms", "3600001"), NODE, UNIT, NOW).reason());
        assertEquals("number", LoomStandbyGate.validateToken(with("expected_lease_epoch", "x"), NODE, UNIT, NOW).reason());
    }

    @Test
    void rejectsBlankNodeOrMissingUnit() {
        assertFalse(LoomStandbyGate.validateToken(token(), "", UNIT, NOW).accepted());
        assertEquals("unit", LoomStandbyGate.validateToken(with("unit", ""), NODE, UNIT, NOW).reason());
    }

    @Test
    void gateConfigRejectsWorldDirectorySymlinkAndInvalidRanges() throws Exception {
        final Path worldDirectory = Files.createTempDirectory("loom-standby-world");
        final Path outsideDirectory = Files.createTempDirectory("loom-standby-outside");
        final Path worldLink = Files.createSymbolicLink(outsideDirectory.resolve("world-link"), worldDirectory);
        final ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.standbyEnabled = true;
        config.nodeId = NODE;
        config.standbyActivationFile = worldDirectory.resolve("standby.activation").toString();
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyActivationFile = worldLink.resolve("standby.activation").toString();
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyActivationFile = outsideDirectory.resolve("standby.activation").toString();
        config.standbyPollMillis = 10;
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyPollMillis = 200;
        config.standbyWaitTimeoutMillis = -1;
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyWaitTimeoutMillis = 0;
        config.standbyWaitLogIntervalMillis = 500;
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyWaitLogIntervalMillis = 30_000;
        config.standbyUnit = " ";
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, worldDirectory));
        config.standbyUnit = UNIT;
        assertEquals(outsideDirectory.toRealPath().resolve("standby.activation").toString(),
                LoomStandbyGate.gateFromConfig(config, worldDirectory).activationFile());
    }

    @Test
    void usedNonceEntriesAreParsedByFirstFieldAndPersistedDurably() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-used");
        final Path usedFile = directory.resolve("standby.activation.used");
        Files.writeString(usedFile, NONCE + " 123 456\nother 1 2\n", StandardCharsets.UTF_8);
        final var parsed = LoomStandbyGate.readUsedNonces(usedFile);
        assertTrue(parsed.contains(NONCE));
        assertTrue(parsed.contains("other"));
        assertFalse(parsed.contains(NONCE + " 123 456"));
        final Path second = directory.resolve("second.used");
        final LoomStandbyGate.Token token = new LoomStandbyGate.Token(NODE, NODE, UNIT, 3L, 2L, NONCE, NOW, 30000L);
        assertTrue(LoomStandbyGate.recordUsedNonce(second, token));
        assertTrue(LoomStandbyGate.readUsedNonces(second).contains(NONCE));
        final Path unreadable = directory.resolve("unreadable.used");
        Files.createDirectory(unreadable);
        assertThrows(IllegalStateException.class, () -> LoomStandbyGate.readUsedNonces(unreadable));
    }

    @Test
    void awaitActivationTimesOutAndFailsClosedWithoutToken() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-timeout");
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> future = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 150, 1000)));
            final ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> future.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IllegalStateException);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void awaitActivationAcceptsValidTokenConsumesItAndRecordsNonce() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-gate-accept");
        final Path tokenPath = directory.resolve("standby.activation");
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> future = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 5000, 1000)));
            Thread.sleep(150);
            writeAtomic(tokenPath, tokenAt(System.currentTimeMillis()));
            future.get(5, TimeUnit.SECONDS);
            assertFalse(Files.exists(tokenPath));
            awaitRejectedOrConsumed(directory, "standby.activation.consumed-" + NONCE);
            assertTrue(Files.readString(directory.resolve("standby.activation.used")).contains(NONCE));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void awaitActivationRejectsExpiredTokenThenAcceptsValidOne() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-gate-expired");
        final Path tokenPath = directory.resolve("standby.activation");
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> future = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 5000, 1000)));
            Thread.sleep(150);
            writeAtomic(tokenPath, tokenAt(System.currentTimeMillis() - 60_000L));
            waitForFile(directory, ".rejected-");
            writeAtomic(tokenPath, tokenAt(System.currentTimeMillis()));
            future.get(5, TimeUnit.SECONDS);
            assertTrue(Files.exists(directory.resolve("standby.activation.consumed-" + NONCE)));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void awaitActivationRejectsReplayedNonceWithinTtl() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-gate-replay");
        final Path tokenPath = directory.resolve("standby.activation");
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> first = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 5000, 1000)));
            Thread.sleep(150);
            writeAtomic(tokenPath, tokenAt(System.currentTimeMillis()));
            first.get(5, TimeUnit.SECONDS);
            final Future<?> second = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 800, 1000)));
            Thread.sleep(150);
            writeAtomic(tokenPath, tokenAt(System.currentTimeMillis()));
            final ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> second.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IllegalStateException);
            waitForFile(directory, ".rejected-");
        } finally {
            executor.shutdownNow();
        }
    }

    private static void awaitRejectedOrConsumed(Path directory, String exactName) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!Files.exists(directory.resolve(exactName))) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + exactName);
            }
            Thread.sleep(25);
        }
    }
}