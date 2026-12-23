package io.multipaper.shreddedpaper.loom;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.util.Set;

/**
 * Loopback-only read-only HTTP server exposing the PR A GlobalWorldDataReadiness snapshot.
 *
 * <p>Default disabled. When enabled, bind must be loopback and a 32+ byte token file must be
 * owned by the current user with no group/other permissions. There is no query/body, no
 * mutation, no token logging and no public bind. Rotation requires updating the file and
 * restarting the server; the server reads the token once at startup.</p>
 */
public final class LoomGlobalWorldDataReadinessServer {
    public static final String PATH = "/loom/v1/global-world-data-readiness";
    private static final Object LOCK = new Object();
    private static HttpServer server;
    private static int boundPort = -1;
    private static byte[] token;
    private static ShreddedPaperConfiguration.Loom startedConfig;

    private LoomGlobalWorldDataReadinessServer() {
    }

    static void startIfEnabled(ShreddedPaperConfiguration.Loom config) {
        if (config == null || !config.readinessEnabled) {
            return;
        }
        synchronized (LOCK) {
            if (server != null) {
                return;
            }
            try {
                final String listen = config.readinessListen == null ? "" : config.readinessListen.trim();
                final int separator = listen.lastIndexOf(':');
                if (separator <= 0 || separator == listen.length() - 1) {
                    throw new IllegalStateException("loom.readiness-listen must be host:port");
                }
                String host = listen.substring(0, separator);
                if (host.startsWith("[") && host.endsWith("]")) {
                    host = host.substring(1, host.length() - 1);
                }
                final int port = Integer.parseInt(listen.substring(separator + 1));
                if (port < 0 || port > 65535) {
                    throw new IllegalStateException("loom.readiness-listen port out of range");
                }
                final InetAddress address = InetAddress.getByName(host);
                if (!address.isLoopbackAddress()) {
                    throw new IllegalStateException("loom.readiness-listen must bind a loopback address");
                }
                token = readToken(config.readinessTokenFile);
                final HttpServer candidate = HttpServer.create(new InetSocketAddress(address, port), 0);
                candidate.createContext(PATH, LoomGlobalWorldDataReadinessServer::handle);
                startedConfig = config;
                candidate.start();
                server = candidate;
                boundPort = candidate.getAddress().getPort();
            } catch (IOException | RuntimeException failure) {
                stopLocked();
                throw new IllegalStateException("PR A readiness endpoint failed to start: " + failure.getMessage(), failure);
            }
        }
    }

    private static byte[] readToken(String tokenFile) {
        if (tokenFile == null || tokenFile.isBlank()) {
            throw new IllegalStateException("loom.readiness-token-file is required when readiness is enabled");
        }
        final Path path = Paths.get(tokenFile);
        if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("readiness token must be a regular non-symlink file");
        }
        try {
            final Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(path);
            if (permissions.contains(PosixFilePermission.GROUP_READ) || permissions.contains(PosixFilePermission.GROUP_WRITE)
                    || permissions.contains(PosixFilePermission.GROUP_EXECUTE)
                    || permissions.contains(PosixFilePermission.OTHERS_READ)
                    || permissions.contains(PosixFilePermission.OTHERS_WRITE)
                    || permissions.contains(PosixFilePermission.OTHERS_EXECUTE)) {
                throw new IllegalStateException("readiness token file must not be group/other accessible");
            }
            final String owner = Files.getOwner(path).getName();
            final String current = System.getProperty("user.name", "");
            if (!owner.equals(current)) {
                throw new IllegalStateException("readiness token file must be owned by the current user");
            }
        } catch (IOException | UnsupportedOperationException failure) {
            throw new IllegalStateException("cannot validate readiness token permissions: " + failure.getMessage(), failure);
        }
        try {
            final byte[] raw = Files.readAllBytes(path);
            final String value = new String(raw, StandardCharsets.UTF_8).trim();
            if (value.length() < 32) {
                throw new IllegalStateException("readiness token must be at least 32 characters");
            }
            return value.getBytes(StandardCharsets.UTF_8);
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read readiness token file", failure);
        }
    }

    private static void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
                return;
            }
            if (exchange.getRequestURI().getRawQuery() != null || exchange.getRequestURI().getPath() == null
                    || !exchange.getRequestURI().getPath().equals(PATH)) {
                respond(exchange, 404, "{\"error\":\"not_found\"}");
                return;
            }
            final Headers headers = exchange.getRequestHeaders();
            final String contentLength = headers.getFirst("Content-Length");
            if (contentLength != null && !contentLength.equals("0")) {
                respond(exchange, 400, "{\"error\":\"body_not_allowed\"}");
                return;
            }
            final String authorization = headers.getFirst("Authorization");
            final byte[] presented = authorization != null && authorization.startsWith("Bearer ")
                    ? authorization.substring("Bearer ".length()).getBytes(StandardCharsets.UTF_8) : new byte[0];
            final byte[] expected = token;
            final boolean authorized = expected != null && MessageDigest.isEqual(expected, presented);
            if (!authorized) {
                respond(exchange, 401, "{\"error\":\"unauthorized\"}");
                return;
            }
            final byte[] body = LoomGlobalWorldDataReadiness.snapshotJson(currentConfig()).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        } catch (RuntimeException failure) {
            respond(exchange, 500, "{\"error\":\"internal_error\"}");
        } finally {
            exchange.close();
        }
    }

    private static ShreddedPaperConfiguration.Loom currentConfig() {
        return startedConfig;
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    static void stop() {
        synchronized (LOCK) {
            stopLocked();
        }
    }

    private static void stopLocked() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        boundPort = -1;
        token = null;
        startedConfig = null;
    }

    static int boundPort() {
        synchronized (LOCK) {
            return boundPort;
        }
    }
}
