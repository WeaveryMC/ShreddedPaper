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
import static org.junit.jupiter.api.Assertions.assertNull;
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
                poll, timeout, logInterval, java.util.Map.of(), false, "");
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
        assertEquals("protocol_version", LoomStandbyGate.validateToken(with("protocol_version", "3"), NODE, UNIT, NOW).reason());
        assertEquals("signature_key_unknown", LoomStandbyGate.validateToken(with("protocol_version", "2"), NODE, UNIT, NOW).reason());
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
        final LoomStandbyGate.Token token = new LoomStandbyGate.Token("1", NODE, NODE, UNIT, 3L, 2L, NONCE, NOW, 30000L, "", "", "", 0L);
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

    private static java.security.KeyPair ed25519KeyPair() throws Exception {
        return java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static String rawPublicKeyBase64(java.security.PublicKey key) {
        final byte[] der = key.getEncoded();
        final byte[] raw = java.util.Arrays.copyOfRange(der, der.length - 32, der.length);
        return java.util.Base64.getEncoder().encodeToString(raw);
    }

    private static String signedToken(java.security.PrivateKey privateKey, String keyId, String nonce, long issuedAt,
                                      String node, String owner, String unit, long generation, long expectedEpoch,
                                      String coordinator, String revision, long authorityEpoch, long ttl) throws Exception {
        final String fields = String.join("\n",
                "protocol_version=2",
                "node_id=" + node,
                "owner_node_id=" + owner,
                "unit=" + unit,
                "placement_generation=" + generation,
                "expected_lease_epoch=" + expectedEpoch,
                "activation_nonce=" + nonce,
                "issued_at_ms=" + issuedAt,
                "ttl_ms=" + ttl,
                "coordinator_node_id=" + coordinator,
                "placement_revision=" + revision,
                "authority_epoch=" + authorityEpoch) + "\n";
        final String canonical = "loom-standby-activation-v2\n" + fields;
        final java.security.Signature signer = java.security.Signature.getInstance("Ed25519");
        signer.initSign(privateKey);
        signer.update(canonical.getBytes(StandardCharsets.UTF_8));
        return fields + "key_id=" + keyId + "\nsignature=" + java.util.HexFormat.of().formatHex(signer.sign()) + "\n";
    }

    @Test
    void acceptsSignedV2TokenWithTrustedKey() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final String value = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW, NODE, NODE,
                UNIT, 5L, 0L, "coordinator", "rev-1", 0L, 30000L);
        final LoomStandbyGate.Validation validation = LoomStandbyGate.validateToken(value, NODE, UNIT, NOW + 1000L,
                java.util.Map.of("key-1", rawPublicKeyBase64(pair.getPublic())), true, "coordinator");
        assertTrue(validation.accepted(), validation.reason());
        assertEquals("2", validation.token().protocol());
        assertEquals("key-1", validation.token().keyId());
        assertEquals("rev-1", validation.token().placementRevision());
        assertEquals("coordinator", validation.token().coordinatorNodeId());
        assertEquals(0L, validation.token().authorityEpoch());
    }

    @Test
    void rejectsUnsignedV1TokenWhenSignatureIsRequired() {
        assertEquals("signature_required", LoomStandbyGate.validateToken(token(), NODE, UNIT, NOW,
                java.util.Map.of(), true, "").reason());
    }

    @Test
    void rejectsSignedTokenWithUnknownKeyOrBadSignature() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final String value = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW, NODE, NODE,
                UNIT, 5L, 0L, "coordinator", "rev-1", 0L, 30000L);
        assertEquals("signature_key_unknown", LoomStandbyGate.validateToken(value, NODE, UNIT, NOW,
                java.util.Map.of(), true, "").reason());
        assertEquals("signature_invalid", LoomStandbyGate.validateToken(value, NODE, UNIT, NOW,
                java.util.Map.of("key-1", rawPublicKeyBase64(ed25519KeyPair().getPublic())), true, "").reason());
        final String tampered = value.replace("unit=main-region", "unit=other-unit");
        assertEquals("signature_invalid", LoomStandbyGate.validateToken(tampered, NODE, UNIT, NOW,
                java.util.Map.of("key-1", rawPublicKeyBase64(pair.getPublic())), true, "").reason());
    }

    @Test
    void signedTokenRejectsWrongCoordinatorAndMissingRevision() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final java.util.Map<String, String> keys = java.util.Map.of("key-1", rawPublicKeyBase64(pair.getPublic()));
        final String wrongCoordinator = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW,
                NODE, NODE, UNIT, 5L, 0L, "other-coordinator", "rev-1", 0L, 30000L);
        assertEquals("coordinator_mismatch", LoomStandbyGate.validateToken(wrongCoordinator, NODE, UNIT, NOW,
                keys, true, "coordinator").reason());
        final String missingRevision = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW,
                NODE, NODE, UNIT, 5L, 0L, "coordinator", "", 0L, 30000L);
        assertEquals("placement_revision", LoomStandbyGate.validateToken(missingRevision, NODE, UNIT, NOW,
                keys, true, "coordinator").reason());
    }

    @Test
    void properlySignedWrongNodeReportsNodeMismatch() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final String value = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW, "node-a",
                "node-a", UNIT, 5L, 0L, "coordinator", "rev-1", 0L, 30000L);
        assertEquals("node_id_mismatch", LoomStandbyGate.validateToken(value, NODE, UNIT, NOW,
                java.util.Map.of("key-1", rawPublicKeyBase64(pair.getPublic())), true, "coordinator").reason());
    }

    @Test
    void statePersistsAndRejectsStaleGenerationAndEpoch() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-state");
        final Path stateFile = directory.resolve("standby.activation.state");
        assertFalse(LoomStandbyGate.readStandbyState(stateFile).present());
        final LoomStandbyGate.Token first = new LoomStandbyGate.Token("2", NODE, NODE, UNIT, 5L, 0L, NONCE, NOW, 30000L,
                "key-1", "rev-1", "coordinator", 1L);
        assertTrue(LoomStandbyGate.writeStandbyState(stateFile, first));
        final LoomStandbyGate.StandbyState state = LoomStandbyGate.readStandbyState(stateFile);
        assertTrue(state.present());
        assertEquals(5L, state.generation());
        assertEquals(1L, state.epoch());
        assertEquals("stale_generation", LoomStandbyGate.standbyStateRejection(first, state));
        final LoomStandbyGate.Token sameGeneration = new LoomStandbyGate.Token("2", NODE, NODE, UNIT, 5L, 0L, NONCE, NOW,
                30000L, "key-1", "rev-2", "coordinator", 1L);
        assertEquals("stale_generation", LoomStandbyGate.standbyStateRejection(sameGeneration, state));
        final LoomStandbyGate.Token lowerEpoch = new LoomStandbyGate.Token("2", NODE, NODE, UNIT, 6L, 0L, NONCE, NOW,
                30000L, "key-1", "rev-2", "coordinator", 0L);
        assertEquals("stale_epoch", LoomStandbyGate.standbyStateRejection(lowerEpoch, state));
        final LoomStandbyGate.Token newer = new LoomStandbyGate.Token("2", NODE, NODE, UNIT, 6L, 0L, NONCE, NOW, 30000L,
                "key-1", "rev-2", "coordinator", 1L);
        assertNull(LoomStandbyGate.standbyStateRejection(newer, state));
        Files.writeString(stateFile, "generation=broken\nepoch=1\n", StandardCharsets.UTF_8);
        assertThrows(IllegalStateException.class, () -> LoomStandbyGate.readStandbyState(stateFile));
    }

    @Test
    void gateConfigParsesTrustKeysAndRejectsInvalidKeyEntries() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.standbyEnabled = true;
        config.nodeId = NODE;
        config.standbyActivationFile = "loom-standby.activation";
        config.standbyTrustKeys = java.util.Set.of("key-1=" + rawPublicKeyBase64(pair.getPublic()));
        config.standbyRequireSignature = true;
        config.standbyCoordinatorId = "coordinator";
        final LoomStandbyGate.Gate gate = LoomStandbyGate.gateFromConfig(config, null);
        assertTrue(gate.trustKeys().containsKey("key-1"));
        assertTrue(gate.requireSignature());
        assertEquals("coordinator", gate.expectedCoordinatorId());
        config.standbyTrustKeys = java.util.Set.of("bad-entry");
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, null));
        config.standbyTrustKeys = java.util.Set.of("key-1=not-base64");
        assertThrows(IllegalArgumentException.class, () -> LoomStandbyGate.gateFromConfig(config, null));
    }

    @Test
    void signedTokenMissingFieldsRejected() throws Exception {
        final java.security.KeyPair pair = ed25519KeyPair();
        final String base = signedToken(pair.getPrivate(), "key-1", "fedcba9876543210fedcba9876543210", NOW, NODE, NODE,
                UNIT, 5L, 0L, "coordinator", "rev-1", 0L, 30000L);
        final java.util.Map<String, String> keys = java.util.Map.of("key-1", rawPublicKeyBase64(pair.getPublic()));
        assertEquals("signature_key_unknown", LoomStandbyGate.validateToken(base.replace("key_id=key-1\n", ""),
                NODE, UNIT, NOW, keys, true, "coordinator").reason());
        final int signatureIndex = base.indexOf("signature=");
        assertEquals("signature_invalid", LoomStandbyGate.validateToken(base.substring(0, signatureIndex),
                NODE, UNIT, NOW, keys, true, "coordinator").reason());
        assertEquals("coordinator_node_id", LoomStandbyGate.validateToken(
                base.replace("coordinator_node_id=coordinator\n", ""), NODE, UNIT, NOW, keys, true, "coordinator").reason());
        assertEquals("placement_revision", LoomStandbyGate.validateToken(
                base.replace("placement_revision=rev-1\n", ""), NODE, UNIT, NOW, keys, true, "coordinator").reason());
        assertEquals("authority_epoch", LoomStandbyGate.validateToken(
                base.replace("authority_epoch=0\n", ""), NODE, UNIT, NOW, keys, true, "coordinator").reason());
    }

    @Test
    void knownAnswerSignedVectorVerifies() {
        // Vector generated independently with Go crypto/ed25519 (seed bytes 0..31):
        // public key A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=, canonical payload listed below.
        final String publicKey = "A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=";
        final String signature = "187c89c77f73ad53d87400209f0ba4bf8906ea4ec3dd1e9c558cf276a6a5d462420218482c637853edb86c6b6d5e04434e6441595051e456f8af0d452d0ff102";
        final String value = String.join("\n",
                "protocol_version=2", "node_id=node-b", "owner_node_id=node-b", "unit=main-region",
                "placement_generation=2", "expected_lease_epoch=0",
                "activation_nonce=0123456789abcdef0123456789abcdef", "issued_at_ms=1700000000000", "ttl_ms=30000",
                "coordinator_node_id=coordinator", "placement_revision=vector-rev-1", "authority_epoch=0",
                "key_id=vector-1", "signature=" + signature) + "\n";
        final LoomStandbyGate.Validation validation = LoomStandbyGate.validateToken(value, NODE, UNIT,
                1_700_000_001_000L, java.util.Map.of("vector-1", publicKey), true, "coordinator");
        assertTrue(validation.accepted(), validation.reason());
        assertEquals("vector-1", validation.token().keyId());
        assertEquals("vector-rev-1", validation.token().placementRevision());
    }

    @Test
    void awaitActivationCorruptStateFailsClosed() throws Exception {
        final Path directory = Files.createTempDirectory("loom-standby-corrupt-state");
        Files.writeString(directory.resolve("standby.activation.state"), "generation=broken\nepoch=0\n",
                StandardCharsets.UTF_8);
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<?> future = executor.submit(() -> LoomStandbyGate.awaitActivation(gate(directory, 50, 1000, 1000)));
            final ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> future.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IllegalStateException);
        } finally {
            executor.shutdownNow();
        }
    }
}
