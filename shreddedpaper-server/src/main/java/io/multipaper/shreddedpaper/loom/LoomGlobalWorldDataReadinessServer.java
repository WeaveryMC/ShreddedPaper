package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Loopback-only read-only HTTP server exposing the PR A GlobalWorldDataReadiness snapshot.
 *
 * <p>Default disabled. When enabled: loopback bind only, Bearer token from a 0600
 * regular non-symlink file owned by the current user and outside the world directory,
 * GET only, no query/body/Transfer-Encoding, SO_TIMEOUT <=500ms, request header/response
 * bounds <=64KiB, no writes and no token logging. Rotation requires file replacement and
 * an approved server restart.</p>
 */
public final class LoomGlobalWorldDataReadinessServer {
    public static final String PATH = "/loom/v1/global-world-data-readiness";
    private static final int REQUEST_TIMEOUT_MS = 500;
    private static final int MAX_HEADER_BYTES = 16 * 1024;
    private static final int MAX_RESPONSE_BYTES = 64 * 1024;
    private static final Object LOCK = new Object();
    private static ServerSocket serverSocket;
    private static Thread acceptThread;
    private static ExecutorService clients;
    private static final Set<Socket> ACTIVE = Collections.newSetFromMap(new ConcurrentHashMap<>());
    private static volatile boolean running;
    private static int boundPort = -1;
    private static byte[] token;
    private static ShreddedPaperConfiguration.Loom startedConfig;

    private LoomGlobalWorldDataReadinessServer() {
    }

    static void startIfEnabled(ShreddedPaperConfiguration.Loom config) {
        startIfEnabled(config, null);
    }

    static void startIfEnabled(ShreddedPaperConfiguration.Loom config, Path worldRoot) {
        if (config == null || !config.readinessEnabled) {
            return;
        }
        synchronized (LOCK) {
            if (running) {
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
                token = readToken(config.readinessTokenFile, worldRoot);
                final ServerSocket candidate = new ServerSocket();
                candidate.setReuseAddress(false);
                candidate.bind(new InetSocketAddress(address, port), 8);
                candidate.setSoTimeout(REQUEST_TIMEOUT_MS);
                serverSocket = candidate;
                boundPort = candidate.getLocalPort();
                startedConfig = config;
                clients = Executors.newCachedThreadPool(runnable -> {
                    final Thread thread = new Thread(runnable, "LoomWorldDataReadiness-http");
                    thread.setDaemon(true);
                    return thread;
                });
                running = true;
                acceptThread = new Thread(LoomGlobalWorldDataReadinessServer::acceptLoop, "LoomWorldDataReadiness-accept");
                acceptThread.setDaemon(true);
                acceptThread.start();
            } catch (IOException | RuntimeException failure) {
                stopLocked();
                throw new IllegalStateException("PR A readiness endpoint failed to start: " + failure.getMessage(), failure);
            }
        }
    }

    private static void acceptLoop() {
        while (running) {
            final Socket socket;
            try {
                socket = serverSocket.accept();
            } catch (SocketTimeoutException timeout) {
                continue;
            } catch (IOException failure) {
                if (running) {
                    // Endpoint is stopped/failed; stop accepting. Existing clients finish/fail bounded.
                    running = false;
                }
                return;
            }
            ACTIVE.add(socket);
            try {
                clients.execute(() -> {
                    try {
                        handle(socket);
                    } finally {
                        ACTIVE.remove(socket);
                        try {
                            socket.close();
                        } catch (IOException ignored) {
                        }
                    }
                });
            } catch (RuntimeException rejected) {
                ACTIVE.remove(socket);
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private static void handle(Socket socket) {
        try {
            socket.setSoTimeout(REQUEST_TIMEOUT_MS);
            final InputStream input = socket.getInputStream();
            final String requestLine = readLine(input, MAX_HEADER_BYTES);
            if (requestLine == null) {
                return;
            }
            final String[] parts = requestLine.split(" ", 3);
            if (parts.length != 3 || !parts[2].startsWith("HTTP/1.")) {
                respond(socket, 400, "bad_request");
                return;
            }
            final Map<String, String> headers = new HashMap<>();
            int headerBytes = requestLine.length();
            for (;;) {
                final String line = readLine(input, MAX_HEADER_BYTES);
                if (line == null) {
                    return;
                }
                if (line.isEmpty()) {
                    break;
                }
                headerBytes += line.length();
                if (headerBytes > MAX_HEADER_BYTES) {
                    respond(socket, 400, "headers_too_large");
                    return;
                }
                final int colon = line.indexOf(':');
                if (colon <= 0) {
                    respond(socket, 400, "bad_header");
                    return;
                }
                headers.put(line.substring(0, colon).trim().toLowerCase(java.util.Locale.ROOT),
                        line.substring(colon + 1).trim());
            }
            if (!"GET".equals(parts[0])) {
                respond(socket, 405, "method_not_allowed");
                return;
            }
            if (!PATH.equals(parts[1])) {
                respond(socket, 404, "not_found");
                return;
            }
            if (headers.containsKey("transfer-encoding")) {
                respond(socket, 400, "chunked_not_allowed");
                return;
            }
            final String contentLength = headers.get("content-length");
            if (contentLength != null && !contentLength.equals("0")) {
                respond(socket, 400, "body_not_allowed");
                return;
            }
            final byte[] expected = token;
            final String authorization = headers.get("authorization");
            final byte[] presented = authorization != null && authorization.startsWith("Bearer ")
                    ? authorization.substring("Bearer ".length()).getBytes(StandardCharsets.UTF_8) : new byte[0];
            if (expected == null || !MessageDigest.isEqual(expected, presented)) {
                respond(socket, 401, "unauthorized");
                return;
            }
            final ShreddedPaperConfiguration.Loom config = startedConfig;
            final byte[] body = LoomGlobalWorldDataReadiness.snapshotJson(config).getBytes(StandardCharsets.UTF_8);
            if (body.length > MAX_RESPONSE_BYTES) {
                respond(socket, 500, "response_too_large");
                return;
            }
            write(socket, 200, body);
        } catch (SocketTimeoutException timeout) {
            // Request/response bound exceeded; close without hanging.
        } catch (IOException | RuntimeException failure) {
            // Never log tokens; close the connection.
        }
    }

    private static String readLine(InputStream input, int maxBytes) throws IOException {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        int previous = -1;
        while (out.size() <= maxBytes) {
            final int value = input.read();
            if (value < 0) {
                return out.size() == 0 ? null : out.toString(StandardCharsets.ISO_8859_1);
            }
            if (value == '\n') {
                byte[] bytes = out.toByteArray();
                int length = bytes.length;
                if (length > 0 && bytes[length - 1] == '\r') {
                    length--;
                }
                return new String(bytes, 0, length, StandardCharsets.ISO_8859_1);
            }
            out.write(value);
            previous = value;
        }
        if (previous >= 0) {
            throw new IOException("header line too long");
        }
        return null;
    }

    private static void respond(Socket socket, int status, String error) throws IOException {
        write(socket, status, ("{\"error\":\"" + error + "\"}").getBytes(StandardCharsets.UTF_8));
    }

    private static void write(Socket socket, int status, byte[] body) throws IOException {
        final String reason = switch (status) {
            case 200 -> "OK";
            case 400 -> "Bad Request";
            case 401 -> "Unauthorized";
            case 404 -> "Not Found";
            case 405 -> "Method Not Allowed";
            default -> "Internal Server Error";
        };
        final OutputStream out = socket.getOutputStream();
        final String head = "HTTP/1.1 " + status + " " + reason + "\r\n"
                + "Content-Type: application/json\r\n"
                + "Cache-Control: no-store\r\n"
                + "Connection: close\r\n"
                + "Content-Length: " + body.length + "\r\n\r\n";
        out.write(head.getBytes(StandardCharsets.ISO_8859_1));
        out.write(body);
        out.flush();
    }

    private static byte[] readToken(String tokenFile, Path worldRoot) {
        if (tokenFile == null || tokenFile.isBlank()) {
            throw new IllegalStateException("loom.readiness-token-file is required when readiness is enabled");
        }
        final Path path = Paths.get(tokenFile).toAbsolutePath().normalize();
        if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("readiness token must be a regular non-symlink file");
        }
        try {
            final Path realToken = path.toRealPath();
            if (worldRoot != null) {
                final Path root = worldRoot.toAbsolutePath().normalize();
                final Path realRoot = Files.exists(root) ? root.toRealPath() : root;
                if (realToken.startsWith(realRoot)) {
                    throw new IllegalStateException("readiness token file must be outside the world directory");
                }
            }
            final Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(realToken);
            if (!permissions.equals(EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE))) {
                throw new IllegalStateException("readiness token file must be exactly 0600");
            }
            final String owner = Files.getOwner(realToken).getName();
            final String current = System.getProperty("user.name", "");
            if (!owner.equals(current)) {
                throw new IllegalStateException("readiness token file must be owned by the current user");
            }
            final String value = new String(Files.readAllBytes(realToken), StandardCharsets.UTF_8).trim();
            if (value.length() < 32) {
                throw new IllegalStateException("readiness token must be at least 32 characters");
            }
            return value.getBytes(StandardCharsets.UTF_8);
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read readiness token file", failure);
        }
    }

    static void stop() {
        synchronized (LOCK) {
            stopLocked();
        }
    }

    private static void stopLocked() {
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
            serverSocket = null;
        }
        for (Socket socket : ACTIVE) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
        ACTIVE.clear();
        if (clients != null) {
            clients.shutdownNow();
            try {
                clients.awaitTermination(500, TimeUnit.MILLISECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
            clients = null;
        }
        if (acceptThread != null) {
            try {
                acceptThread.join(1000);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
            acceptThread = null;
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
