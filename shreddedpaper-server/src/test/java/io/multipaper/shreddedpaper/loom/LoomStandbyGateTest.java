package io.multipaper.shreddedpaper.loom;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomStandbyGateTest {
    private static final String NODE = "node-b";
    private static final long NOW = 1_800_000_000_000L;

    private static String token() {
        return String.join("\n",
                "protocol_version=1",
                "node_id=node-b",
                "owner_node_id=node-b",
                "unit=main-region",
                "placement_generation=3",
                "expected_lease_epoch=2",
                "activation_nonce=0123456789abcdef0123456789abcdef",
                "issued_at_ms=" + NOW,
                "ttl_ms=30000");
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

    @Test
    void acceptsValidTokenBoundToNode() {
        final LoomStandbyGate.Validation validation = LoomStandbyGate.validateToken(token(), NODE, NOW + 1_000L);
        assertTrue(validation.accepted(), validation.reason());
        assertEquals("main-region", validation.token().unit());
        assertEquals(3L, validation.token().placementGeneration());
        assertEquals(2L, validation.token().expectedLeaseEpoch());
        assertEquals("node-b", validation.token().nodeId());
    }

    @Test
    void acceptsAtTtlBoundaryAndRejectsOneMillisecondAfter() {
        assertTrue(LoomStandbyGate.validateToken(token(), NODE, NOW + 30_000L).accepted());
        assertEquals("expired", LoomStandbyGate.validateToken(token(), NODE, NOW + 30_001L).reason());
    }

    @Test
    void rejectsWrongNodeOrOwner() {
        assertEquals("node_id_mismatch", LoomStandbyGate.validateToken(with("node_id", "node-a"), NODE, NOW).reason());
        assertEquals("owner_mismatch", LoomStandbyGate.validateToken(with("owner_node_id", "node-a"), NODE, NOW).reason());
    }

    @Test
    void rejectsExpiredAndNotYetValidTokens() {
        assertEquals("expired", LoomStandbyGate.validateToken(token(), NODE, NOW + 60_000L).reason());
        assertEquals("not_yet_valid",
                LoomStandbyGate.validateToken(with("issued_at_ms", Long.toString(NOW + 60_000L)), NODE, NOW).reason());
    }

    @Test
    void rejectsBadProtocolNonceGenerationAndTtl() {
        assertEquals("protocol_version", LoomStandbyGate.validateToken(with("protocol_version", "2"), NODE, NOW).reason());
        assertEquals("nonce", LoomStandbyGate.validateToken(with("activation_nonce", "short"), NODE, NOW).reason());
        assertEquals("placement_generation",
                LoomStandbyGate.validateToken(with("placement_generation", "0"), NODE, NOW).reason());
        assertEquals("ttl", LoomStandbyGate.validateToken(with("ttl_ms", "3600001"), NODE, NOW).reason());
        assertEquals("number", LoomStandbyGate.validateToken(with("expected_lease_epoch", "x"), NODE, NOW).reason());
    }

    @Test
    void rejectsBlankNodeOrMissingUnit() {
        assertFalse(LoomStandbyGate.validateToken(token(), "", NOW).accepted());
        assertEquals("unit", LoomStandbyGate.validateToken(with("unit", ""), NODE, NOW).reason());
    }
}