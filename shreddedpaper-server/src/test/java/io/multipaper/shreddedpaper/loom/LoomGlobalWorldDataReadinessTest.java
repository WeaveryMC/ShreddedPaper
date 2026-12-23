package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import mc.weavery.loom.region.Lease;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoomGlobalWorldDataReadinessTest {
    private static final String COMMIT = "0123456789abcdef0123456789abcdef01234567";

    @TempDir
    Path tempDir;

    @BeforeEach
    void reset() {
        LoomGlobalWorldDataReadiness.resetForTests();
        LoomGlobalWorldDataReadinessServer.stop();
    }

    @AfterEach
    void cleanup() {
        LoomGlobalWorldDataReadinessServer.stop();
        LoomGlobalWorldDataReadiness.resetForTests();
    }

    private ShreddedPaperConfiguration.Loom config() {
        final ShreddedPaperConfiguration.Loom c = new ShreddedPaperConfiguration().new Loom();
        c.worldDataEnabled = true;
        c.worldDataSaveddataEnabled = true;
        c.worldDataPublishThreads = 4;
        c.nodeId = "node-a";
        c.worldDataWorld = "w8-lab";
        c.leaseDurationMillis = 10000;
        c.renewalIntervalMillis = 2000;
        c.renewalMarginMillis = 2000;
        return c;
    }

    private Lease lease(long epoch, String owner, Instant expires) {
        return new Lease(epoch, owner, Lease.State.LEADER, expires, epoch * 10L);
    }

    @Test
    void snapshotUsesFrozenFieldsAndRealRuntimeState() {
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests(COMMIT);
        LoomGlobalWorldDataReadiness.setLeaseForTests(lease(7L, "node-a", Instant.now().plusSeconds(60)), 2L);
        final ShreddedPaperConfiguration.Loom c = config();
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        final Map<String, Object> map = LoomGlobalWorldDataReadiness.snapshot(c);
        assertTrue((Boolean) map.get("ready"));
        assertTrue((Boolean) map.get("config_ok"));
        assertTrue("shreddedpaper-runtime".equals(map.get("source")));
        assertTrue(LoomGlobalWorldDataReadiness.SCHEMA.equals(map.get("schema")));
        assertTrue(COMMIT.equals(map.get("runtime_commit")));
        assertTrue("w8-lab".equals(map.get("world")));
        assertTrue("node-a".equals(map.get("node_id")));
        assertTrue("node-a".equals(map.get("owner_node")));
        assertTrue(Long.valueOf(7L).equals(map.get("owner_epoch")));
        assertTrue(Long.valueOf(7L).equals(map.get("lease_term")));
        assertTrue(Long.valueOf(7L).equals(map.get("lease_epoch")));
        assertTrue(Long.valueOf(70L).equals(map.get("lease_sequence")));
        assertTrue(((Long) map.get("lease_expires_at_ms")) > System.currentTimeMillis());
        assertTrue(((Long) map.get("last_success_ms")) > 0L);
        assertTrue("READY".equals(map.get("startup_state")));
        assertTrue(Long.valueOf(2L).equals(map.get("lease_lost_count")));
        assertTrue(((Number) map.get("pid")).longValue() > 0L);
        for (String key : new String[]{"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes", "rejected_publishes", "coalesced_publishes"}) {
            assertNotNull(map.get(key), "P0 field " + key);
        }
        assertNotNull(map.get("instance_id"));
        assertTrue(((Map<?, ?>) map.get("config")).get("world_data_enabled").equals(true));
        final Map<?, ?> compat = (Map<?, ?>) map.get("compat");
        for (String key : new String[]{"saveddata_enabled", "strict", "require_saved_data", "check_world_data",
                "parallel_publish", "batch_publish", "lease_fast_path", "startup_retry"}) {
            assertTrue(Boolean.TRUE.equals(compat.get(key)), "compat " + key);
        }
    }

    @Test
    void failsClosedOnLeasePendingStaleAndConfig() {
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests(COMMIT);
        final Instant now = Instant.now();
        final Lease good = lease(7L, "node-a", now.plusSeconds(60));
        final ShreddedPaperConfiguration.Loom c = config();
        final Map<String, Object> detail = new java.util.LinkedHashMap<>();
        // No startup/lease/last-success yet: ready must be false, raw fields still visible.
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, null, 0L, now).get("ready"));
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        final long last = ((Long) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, now).get("last_success_ms"));
        assertTrue((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last)).get("ready"));
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last + 31_000L)).get("ready"));
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, lease(7L, "node-a", now.minusSeconds(1)), 0L, now).get("ready"));
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, lease(7L, "node-b", now.plusSeconds(60)), 0L, now).get("ready"));
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, lease(7L, "node-a", now.plusMillis(1000)), 0L, now).get("ready"));
        LoomGlobalWorldDataReadiness.recordPublishFailure("w8-lab", "level.dat", false, "failed");
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last)).get("ready"));
        final Map<String, Object> red = LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last));
        assertTrue(Long.valueOf(1L).equals(red.get("redirty")) || Integer.valueOf(1).equals(red.get("redirty")));
        LoomGlobalWorldDataReadiness.recordPublishFailure("w8-lab", "data/x.dat", true, "unconfirmed");
        final Map<String, Object> unconfirmed = LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last));
        assertTrue(Integer.valueOf(1).equals(unconfirmed.get("unconfirmed")));
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, Instant.ofEpochMilli(last)).get("ready")); // still one redirty/unconfirmed
        assertEquals("unconfirmed", LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L,
                Instant.ofEpochMilli(last)).get("last_error"),
                "a successful other target must not hide the still-unconfirmed failure");
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "data/x.dat");
        assertTrue((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, now).get("ready"));
        assertEquals("", LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, now).get("last_error"));
        LoomGlobalWorldDataReadiness.markStartupFailed("restore failed");
        final Map<String, Object> failed = LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, now);
        assertFalse((Boolean) failed.get("ready"));
        assertTrue("STARTUP_FAILED".equals(failed.get("startup_state")));
        final ShreddedPaperConfiguration.Loom disabled = config();
        disabled.worldDataSaveddataEnabled = false;
        final Map<String, Object> noSaved = LoomGlobalWorldDataReadiness.snapshotMap(disabled, good, 0L, now);
        assertFalse((Boolean) noSaved.get("config_ok"));
        final ShreddedPaperConfiguration.Loom fallback = config();
        fallback.worldDataRestoreFallbackEnabled = true;
        final Map<String, Object> fb = LoomGlobalWorldDataReadiness.snapshotMap(fallback, good, 0L, now);
        assertFalse((Boolean) ((Map<?, ?>) fb.get("compat")).get("strict"));
        assertFalse((Boolean) fb.get("config_ok"));
        // No valid build commit (override explicitly invalid so a generated test resource cannot make it ready).
        LoomGlobalWorldDataReadiness.resetForTests();
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests("not-a-commit");
        LoomGlobalWorldDataReadiness.setLeaseForTests(good, 0L);
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        assertFalse((Boolean) LoomGlobalWorldDataReadiness.snapshotMap(c, good, 0L, now).get("ready"));
    }


    @Test
    void confirmedPublishWithoutNewCommitDoesNotAdvanceLastSuccessAndRestartClears() {
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests(COMMIT);
        LoomGlobalWorldDataReadiness.setLeaseForTests(lease(7L, "node-a", Instant.now().plusSeconds(60)), 0L);
        final ShreddedPaperConfiguration.Loom c = config();
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishConfirmed("w8-lab", "level.dat", false);
        final Map<String, Object> skipped = LoomGlobalWorldDataReadiness.snapshot(c);
        assertTrue(Long.valueOf(0L).equals(skipped.get("last_success_ms")));
        assertFalse((Boolean) skipped.get("ready"));
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        assertTrue(((Long) LoomGlobalWorldDataReadiness.snapshot(c).get("last_success_ms")) > 0L);
        LoomGlobalWorldDataReadiness.markStartupRestoring();
        final Map<String, Object> restarted = LoomGlobalWorldDataReadiness.snapshot(c);
        assertTrue(Long.valueOf(0L).equals(restarted.get("last_success_ms")));
        assertIntegerOneOrZero(restarted.get("redirty"));
        assertFalse((Boolean) restarted.get("ready"));
    }

    private static void assertIntegerOneOrZero(Object value) {
        final int actual = ((Number) value).intValue();
        assertTrue(actual == 0 || actual == 1, "unexpected count " + value);
    }

    @Test
    void tokenMustBe0600OutsideWorldAndNotSymlink() throws Exception {
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests(COMMIT);
        LoomGlobalWorldDataReadiness.setLeaseForTests(lease(7L, "node-a", Instant.now().plusSeconds(60)), 0L);
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        final ShreddedPaperConfiguration.Loom c = config();
        c.readinessEnabled = true;
        c.readinessListen = "127.0.0.1:0";
        final Path world = tempDir.resolve("world"); Files.createDirectories(world);
        final Path outside = tempDir.resolve("outside-token");
        Files.writeString(outside, "0123456789abcdef0123456789abcdef0123456789abcdef", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("rw-------"));
        c.readinessTokenFile = outside.toString();
        // Inside-world token rejected.
        final Path inside = world.resolve("token");
        Files.copy(outside, inside);
        Files.setPosixFilePermissions(inside, PosixFilePermissions.fromString("rw-------"));
        final ShreddedPaperConfiguration.Loom insideConfig = config();
        insideConfig.readinessEnabled = true; insideConfig.readinessListen = "127.0.0.1:0"; insideConfig.readinessTokenFile = inside.toString();
        assertThrows(IllegalStateException.class, () -> LoomGlobalWorldDataReadinessServer.startIfEnabled(insideConfig, world));
        // 0700 is not the exact 0600 contract.
        Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("rwx------"));
        assertThrows(IllegalStateException.class, () -> LoomGlobalWorldDataReadinessServer.startIfEnabled(c, world));
        // Symlink rejected.
        Files.setPosixFilePermissions(outside, PosixFilePermissions.fromString("rw-------"));
        final Path symlink = tempDir.resolve("link-token"); Files.createSymbolicLink(symlink, outside);
        final ShreddedPaperConfiguration.Loom symlinkConfig = config();
        symlinkConfig.readinessEnabled = true; symlinkConfig.readinessListen = "127.0.0.1:0"; symlinkConfig.readinessTokenFile = symlink.toString();
        assertThrows(IllegalStateException.class, () -> LoomGlobalWorldDataReadinessServer.startIfEnabled(symlinkConfig, world));
        // Valid outside-world 0600 token starts.
        LoomGlobalWorldDataReadinessServer.startIfEnabled(c, world);
        assertTrue(LoomGlobalWorldDataReadinessServer.boundPort() > 0);
        LoomGlobalWorldDataReadinessServer.stop();
    }

    @Test
    void httpLoopbackReadOnlyAuthAndBounds() throws Exception {
        LoomGlobalWorldDataReadiness.setRuntimeCommitForTests(COMMIT);
        LoomGlobalWorldDataReadiness.setLeaseForTests(lease(7L, "node-a", Instant.now().plusSeconds(60)), 0L);
        LoomGlobalWorldDataReadiness.markStartupReady();
        LoomGlobalWorldDataReadiness.recordPublishSuccess("w8-lab", "level.dat");
        final ShreddedPaperConfiguration.Loom c = config();
        c.readinessEnabled = true;
        c.readinessListen = "127.0.0.1:0";
        final Path tokenFile = tempDir.resolve("token");
        Files.writeString(tokenFile, "0123456789abcdef0123456789abcdef0123456789abcdef", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(tokenFile, PosixFilePermissions.fromString("rw-------"));
        c.readinessTokenFile = tokenFile.toString();
        LoomGlobalWorldDataReadinessServer.startIfEnabled(c);
        final int port = LoomGlobalWorldDataReadinessServer.boundPort();
        assertTrue(port > 0);
        final HttpClient client = HttpClient.newHttpClient();
        final String url = "http://127.0.0.1:" + port + LoomGlobalWorldDataReadinessServer.PATH;
        final HttpRequest ok = HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer 0123456789abcdef0123456789abcdef0123456789abcdef").GET().build();
        final HttpResponse<String> response = client.send(ok, HttpResponse.BodyHandlers.ofString());
        assertTrue(response.statusCode() == 200, "status " + response.statusCode());
        assertTrue(response.body().contains("\"source\":\"shreddedpaper-runtime\""));
        assertTrue(response.body().contains("\"ready\":true"));
        final HttpRequest wrong = HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer wrong").GET().build();
        assertTrue(client.send(wrong, HttpResponse.BodyHandlers.ofString()).statusCode() == 401);
        final HttpRequest post = HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer 0123456789abcdef0123456789abcdef0123456789abcdef")
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        assertTrue(client.send(post, HttpResponse.BodyHandlers.ofString()).statusCode() == 405);
        final HttpRequest query = HttpRequest.newBuilder(URI.create(url + "?x=1"))
                .header("Authorization", "Bearer 0123456789abcdef0123456789abcdef0123456789abcdef").GET().build();
        assertTrue(client.send(query, HttpResponse.BodyHandlers.ofString()).statusCode() == 404);
        LoomGlobalWorldDataReadinessServer.stop();
        final ShreddedPaperConfiguration.Loom badBind = config();
        badBind.readinessEnabled = true;
        badBind.readinessListen = "0.0.0.0:0";
        badBind.readinessTokenFile = tokenFile.toString();
        assertThrows(IllegalStateException.class, () -> LoomGlobalWorldDataReadinessServer.startIfEnabled(badBind));
        final ShreddedPaperConfiguration.Loom badToken = config();
        badToken.readinessEnabled = true;
        badToken.readinessListen = "127.0.0.1:0";
        badToken.readinessTokenFile = tempDir.resolve("missing").toString();
        assertThrows(IllegalStateException.class, () -> LoomGlobalWorldDataReadinessServer.startIfEnabled(badToken));
    }

    @Test
    void runtimeCommitSourcePrecedence() {
        final String a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        final String b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        final String c = "cccccccccccccccccccccccccccccccccccccccc";
        assertTrue(a.equals(LoomGlobalWorldDataReadiness.resolveRuntimeCommit(a, b, c)));
        assertTrue(b.equals(LoomGlobalWorldDataReadiness.resolveRuntimeCommit("", b, c)));
        assertTrue(c.equals(LoomGlobalWorldDataReadiness.resolveRuntimeCommit(null, "not-a-commit", c)));
        assertTrue("".equals(LoomGlobalWorldDataReadiness.resolveRuntimeCommit("", "", "short")));
        assertTrue("".equals(LoomGlobalWorldDataReadiness.resolveRuntimeCommit(null, null, null)));
    }

    @Test
    void generatedCommitResourceWhenPresentIs40Hex() throws Exception {
        try (java.io.InputStream input = LoomGlobalWorldDataReadiness.class.getClassLoader()
                .getResourceAsStream("META-INF/loom-runtime-commit.txt")) {
            if (input != null) {
                final String commit = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).trim();
                assertTrue(commit.matches("[0-9a-f]{40}"), "generated commit resource must be 40-hex: " + commit);
            }
        }
    }
}
