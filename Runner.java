import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Local runner for the Java Streams practice page.
 *
 *   cd ~/Desktop/java-streams-practice
 *   java Runner.java
 *
 * then open http://localhost:8765
 *
 * It serves index.html and runs the code the page sends with this machine's Java.
 * The hosted copy (https://amangour214.github.io/java-streams-practice/) can use it
 * too, while it is running on the same computer.
 *
 * It listens on 127.0.0.1 only, and only accepts run requests from those two pages
 * (Host + Origin checks + a custom header that forces a CORS preflight), so other
 * websites open in your browser cannot use it to run code.
 */
public class Runner {
    static final int PORT = Integer.getInteger("port", 8765);
    static final int TIMEOUT_SECONDS = 10;
    static final int MAX_OUTPUT_BYTES = 64 * 1024;
    static final int MAX_SOURCE_BYTES = 512 * 1024;
    static final Set<String> ALLOWED_HOSTS = Set.of("localhost:" + PORT, "127.0.0.1:" + PORT);
    // The page it serves itself, plus the hosted copy on GitHub Pages.
    // Add more with:  java -Dorigins=https://other.example Runner.java
    static final Set<String> ALLOWED_ORIGINS = Stream.concat(
            Stream.of("http://localhost:" + PORT, "http://127.0.0.1:" + PORT, "https://amangour214.github.io"),
            Stream.of(System.getProperty("origins", "").split(",")).map(String::trim).filter(s -> !s.isEmpty()))
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    static final String JAVA = ProcessHandle.current().info().command().orElse("java");

    public static void main(String[] args) throws IOException {
        Path page = Path.of(args.length > 0 ? args[0] : "index.html").toAbsolutePath();
        if (!Files.exists(page)) {
            System.err.println("Can't find " + page);
            System.err.println("Run this from the folder that holds index.html:");
            System.err.println("  cd ~/Desktop/java-streams-practice && java Runner.java");
            System.exit(1);
        }
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), PORT), 0);
        server.createContext("/", ex -> {
            try {
                handle(ex, page);
            } catch (Exception e) {
                send(ex, 500, "text/plain; charset=utf-8", "runner error: " + e);
            } finally {
                ex.close();
            }
        });
        server.setExecutor(Executors.newFixedThreadPool(4));
        server.start();
        System.out.println("Java Streams practice runner (Java " + System.getProperty("java.version") + ")");
        System.out.println("Open http://localhost:" + PORT + "   (Ctrl+C to stop)");
    }

    static void handle(HttpExchange ex, Path page) throws IOException {
        String host = ex.getRequestHeaders().getFirst("Host");
        if (host == null || !ALLOWED_HOSTS.contains(host)) {
            send(ex, 403, "text/plain", "forbidden host");
            return;
        }
        String method = ex.getRequestMethod();
        String path = ex.getRequestURI().getPath();
        String origin = ex.getRequestHeaders().getFirst("Origin");
        boolean allowedOrigin = origin != null && ALLOWED_ORIGINS.contains(origin);
        if (allowedOrigin) {
            var h = ex.getResponseHeaders();
            h.set("Access-Control-Allow-Origin", origin);
            h.set("Access-Control-Expose-Headers", "X-Exit-Code, X-Timed-Out, X-Time-Ms, X-Truncated, X-Java-Version");
            h.set("Vary", "Origin");
        }

        if (method.equals("OPTIONS")) {
            // CORS preflight from the hosted page. Anyone else gets no CORS headers, so the browser blocks them.
            if (!allowedOrigin) {
                send(ex, 403, "text/plain", "forbidden origin");
                return;
            }
            var h = ex.getResponseHeaders();
            h.set("Access-Control-Allow-Methods", "GET, POST");
            h.set("Access-Control-Allow-Headers", "X-Practice-Runner, Content-Type");
            h.set("Access-Control-Allow-Private-Network", "true");
            h.set("Access-Control-Max-Age", "600");
            ex.sendResponseHeaders(204, -1);
            return;
        }

        if (method.equals("GET") && (path.equals("/") || path.equals("/index.html"))) {
            // Read the file on every request so edits to the page show up on reload.
            send(ex, 200, "text/html; charset=utf-8", Files.readString(page));
            return;
        }
        if (method.equals("GET") && path.equals("/ping")) {
            ex.getResponseHeaders().add("X-Java-Version", System.getProperty("java.version"));
            send(ex, 200, "text/plain", "ok");
            return;
        }
        if (method.equals("POST") && path.equals("/run")) {
            if (!allowedOrigin || !"1".equals(ex.getRequestHeaders().getFirst("X-Practice-Runner"))) {
                send(ex, 403, "text/plain", "forbidden");
                return;
            }
            String src = new String(ex.getRequestBody().readNBytes(MAX_SOURCE_BYTES), StandardCharsets.UTF_8);
            run(ex, src);
            return;
        }
        send(ex, 404, "text/plain", "not found");
    }

    static void run(HttpExchange ex, String src) throws IOException {
        Path dir = Files.createTempDirectory("streams-run-");
        try {
            Files.writeString(dir.resolve("Practice.java"), src);
            long t0 = System.nanoTime();
            Process p = new ProcessBuilder(JAVA,
                    "-Xmx256m", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1",
                    "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                    "Practice.java")
                    .directory(dir.toFile())
                    .redirectErrorStream(true)
                    .start();
            p.getOutputStream().close();

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            boolean[] truncated = {false};
            Thread reader = new Thread(() -> {
                try (InputStream in = p.getInputStream()) {
                    byte[] buf = new byte[8192];
                    int n;
                    while ((n = in.read(buf)) > 0) {
                        int room = MAX_OUTPUT_BYTES - out.size();
                        if (room > 0) out.write(buf, 0, Math.min(n, room));
                        if (n > room) truncated[0] = true;
                    }
                } catch (IOException ignored) {
                }
            });
            reader.start();

            boolean finished = p.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (!finished) {
                p.destroyForcibly();
                p.waitFor(5, TimeUnit.SECONDS);
            }
            reader.join(2000);
            long ms = (System.nanoTime() - t0) / 1_000_000;
            int exit = finished ? p.exitValue() : -1;

            var h = ex.getResponseHeaders();
            h.add("X-Exit-Code", String.valueOf(exit));
            h.add("X-Timed-Out", String.valueOf(!finished));
            h.add("X-Time-Ms", String.valueOf(ms));
            h.add("X-Truncated", String.valueOf(truncated[0]));
            System.out.printf("run: exit %d in %d ms%s%n", exit, ms, finished ? "" : " (timed out)");
            send(ex, 200, "text/plain; charset=utf-8", out.toString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            send(ex, 500, "text/plain", "interrupted");
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
            }
        }
    }

    static void send(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}
