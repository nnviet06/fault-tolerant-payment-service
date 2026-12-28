import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures committed transfers/sec (HTTP 201) at each client level, plus every non-201.
 * JDK only, outside the Maven build, so a bare javac/java runs it.
 *
 *   javac -d target/bench tools/LoadDriver.java
 *   java -cp target/bench LoadDriver [baseUrl] [levelsCSV] [warmupSec] [measureSec] [cooldownSec] [wallets] [timings]
 *
 * Defaults: http://localhost:8080  16,32,64  10  30  10  20  false
 *
 * timings=true needs the service run with BENCH_TIMING=true: prints /debug/timings per window.
 * MEASURE_START / MEASURE_END lines let an outside sampler line up with each window.
 * The service and docker compose must already be running.
 */
public final class LoadDriver {

    private static final HttpClient HTTP = HttpClient.newBuilder()
            // 1.x also speaks HTTP/2, 2.x does not: use the same protocol for both
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();

    private static volatile boolean measuring = false;
    private static volatile boolean running = true;
    private static volatile boolean windowOver = false;
    /** Transfers started after the window, while afterWindow was running. */
    static final AtomicLong LATE_COMMITTED = new AtomicLong();
    static final AtomicLong LATE_FAILED = new AtomicLong();
    private static boolean timings = false;

    public static void main(String[] args) throws Exception {
        String baseUrl   = arg(args, 0, "http://localhost:8080");
        String levelsCsv = arg(args, 1, "16,32,64");
        int warmupSec    = Integer.parseInt(arg(args, 2, "10"));
        int measureSec   = Integer.parseInt(arg(args, 3, "30"));
        int cooldownSec  = Integer.parseInt(arg(args, 4, "10"));
        int walletCount  = Integer.parseInt(arg(args, 5, "20"));
        timings          = Boolean.parseBoolean(arg(args, 6, "false"));

        int[] levels = parseLevels(levelsCsv);

        System.out.println("== LoadDriver ==");
        System.out.println("baseUrl=" + baseUrl + " levels=" + levelsCsv
                + " warmupSec=" + warmupSec + " measureSec=" + measureSec
                + " cooldownSec=" + cooldownSec + " wallets=" + walletCount
                + " timings=" + timings + " http=1.1");
        System.out.println("started " + java.time.Instant.now());

        // one shared, heavily-seeded wallet pool for the whole sweep
        List<String> wallets = new ArrayList<>();
        for (int i = 0; i < walletCount; i++) {
            String id = createWallet(baseUrl, "load-" + i);
            deposit(baseUrl, id, 1_000_000_000_000L, UUID.randomUUID().toString());
            wallets.add(id);
        }
        System.out.println("seeded " + wallets.size() + " wallets @ 1e12 minor units each\n");

        List<String> summary = new ArrayList<>();
        summary.add("| clients | window s | committed (201) | throughput tps | non-201 total | breakdown |");
        summary.add("|---|---|---|---|---|---|");

        for (int idx = 0; idx < levels.length; idx++) {
            int clients = levels[idx];
            String row = runLevel(baseUrl, wallets, clients, warmupSec, measureSec, () -> { });
            summary.add(row);
            if (idx < levels.length - 1) {
                System.out.println("cooldown " + cooldownSec + "s (let DB pool drain)...\n");
                Thread.sleep(cooldownSec * 1000L);
            }
        }

        System.out.println("\n== SWEEP SUMMARY ==");
        summary.forEach(System.out::println);
        System.out.println("\nfinished " + java.time.Instant.now());
    }

    interface Step {
        void run() throws Exception;
    }

    /** afterWindow runs when the measuring is over but the clients still send transfers. */
    static String runLevel(String baseUrl, List<String> wallets, int clients, int warmupSec,
                           int measureSec, Step afterWindow) throws Exception {
        System.out.println("--- level: " + clients + " clients ---");
        measuring = false;
        running = true;
        windowOver = false;
        LATE_COMMITTED.set(0);
        LATE_FAILED.set(0);

        AtomicLong committed = new AtomicLong();          // 201 during measure window
        ConcurrentHashMap<Integer, AtomicLong> byStatus = new ConcurrentHashMap<>();
        AtomicLong timeouts = new AtomicLong();
        AtomicLong otherErrors = new AtomicLong();

        List<Thread> threads = new ArrayList<>();
        CountDownLatch ready = new CountDownLatch(clients);
        for (int c = 0; c < clients; c++) {
            Thread t = new Thread(() -> {
                ready.countDown();
                while (running) {
                    String from = wallets.get(ThreadLocalRandom.current().nextInt(wallets.size()));
                    String to;
                    do {
                        to = wallets.get(ThreadLocalRandom.current().nextInt(wallets.size()));
                    } while (to.equals(from));
                    boolean inWindow = measuring;
                    boolean late = windowOver;
                    int status = doTransfer(baseUrl, from, to, timeouts, otherErrors, inWindow);
                    if (late) {
                        (status == 201 ? LATE_COMMITTED : LATE_FAILED).incrementAndGet();
                    }
                    if (inWindow && status > 0) {
                        if (status == 201) {
                            committed.incrementAndGet();
                        } else {
                            byStatus.computeIfAbsent(status, k -> new AtomicLong()).incrementAndGet();
                        }
                    }
                }
            });
            t.setDaemon(true);
            threads.add(t);
            t.start();
        }
        ready.await();

        Thread.sleep(warmupSec * 1000L);          // warm-up: results ignored
        // reset window counters right before measuring
        committed.set(0);
        byStatus.clear();
        timeouts.set(0);
        otherErrors.set(0);
        if (timings) {
            httpCall(baseUrl, "POST", "/debug/timings/reset");
        }
        long t0 = System.nanoTime();
        measuring = true;
        System.out.println("MEASURE_START " + java.time.Instant.now());
        Thread.sleep(measureSec * 1000L);
        measuring = false;
        long windowNanos = System.nanoTime() - t0;
        System.out.println("MEASURE_END " + java.time.Instant.now());
        String timingsJson = timings ? httpCall(baseUrl, "GET", "/debug/timings") : null;
        windowOver = true;
        afterWindow.run();
        running = false;
        for (Thread t : threads) {
            t.join(60_000);
        }

        double windowSec = windowNanos / 1_000_000_000.0;
        long ok = committed.get();
        long to = timeouts.get();
        long other = otherErrors.get();
        long nonStatus = byStatus.values().stream().mapToLong(AtomicLong::get).sum();
        long non201 = nonStatus + to + other;
        double tps = ok / windowSec;

        StringBuilder breakdown = new StringBuilder();
        byStatus.forEach((code, n) -> breakdown.append("HTTP ").append(code)
                .append("=").append(n.get()).append(" "));
        if (to > 0) breakdown.append("timeout=").append(to).append(" ");
        if (other > 0) breakdown.append("other-exc=").append(other).append(" ");
        if (breakdown.length() == 0) breakdown.append("none");

        System.out.printf("clients=%d window=%.2fs committed=%d tps=%.1f non201=%d [%s]%n%n",
                clients, windowSec, ok, tps, non201, breakdown.toString().trim());
        if (timingsJson != null) {
            double meanHoldUs = extractPhaseMean(timingsJson, "H");
            System.out.println("TIMINGS " + timingsJson);
            System.out.printf("busy = tps x mean(H) = %.1f x %.1f us = %.3f%n%n",
                    tps, meanHoldUs, tps * meanHoldUs / 1_000_000.0);
        }

        return String.format("| %d | %.2f | %d | %.1f | %d | %s |",
                clients, windowSec, ok, tps, non201, breakdown.toString().trim());
    }

    private static int doTransfer(String baseUrl, String from, String to,
                                  AtomicLong timeouts, AtomicLong otherErrors, boolean inWindow) {
        String body = "{\"fromWalletId\":\"" + from + "\",\"toWalletId\":\"" + to
                + "\",\"amount\":1}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/transfers"))
                .timeout(Duration.ofSeconds(30))
                .header("content-type", "application/json")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        try {
            HttpResponse<String> r = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
            return r.statusCode();
        } catch (java.net.http.HttpTimeoutException e) {
            if (inWindow) timeouts.incrementAndGet();
            return -1;
        } catch (Exception e) {
            if (inWindow) otherErrors.incrementAndGet();
            return -1;
        }
    }

    // ---------- timings helpers ----------

    private static String httpCall(String baseUrl, String method, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(10))
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> r = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) {
            throw new IllegalStateException(method + " " + path + " -> " + r.statusCode()
                    + " (is the service running with BENCH_TIMING=true?)");
        }
        return r.body();
    }

    /** mean_us of one phase from the /debug/timings JSON: ..."H":{"mean_us":123.4,... */
    private static double extractPhaseMean(String json, String phase) {
        int i = json.indexOf("\"" + phase + "\":{");
        if (i < 0) throw new IllegalStateException("phase " + phase + " not in " + json);
        String needle = "\"mean_us\":";
        int j = json.indexOf(needle, i) + needle.length();
        int end = j;
        while (end < json.length() && "0123456789.-E".indexOf(json.charAt(end)) >= 0) end++;
        return Double.parseDouble(json.substring(j, end));
    }

    // ---------- setup helpers ----------

    static String createWallet(String baseUrl, String owner) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/wallets"))
                .timeout(Duration.ofSeconds(10))
                .header("content-type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"ownerName\":\"" + owner + "\"}"))
                .build();
        HttpResponse<String> r = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 201) {
            throw new IllegalStateException("wallet create failed: " + r.statusCode() + " " + r.body());
        }
        return extract(r.body(), "id");
    }

    static void deposit(String baseUrl, String walletId, long amount, String idemKey)
            throws Exception {
        String body = "{\"walletId\":\"" + walletId + "\",\"amount\":" + amount + "}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/deposits"))
                .timeout(Duration.ofSeconds(10))
                .header("content-type", "application/json")
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> r = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 201) {
            throw new IllegalStateException("seed deposit failed: " + r.statusCode() + " " + r.body());
        }
    }

    /** Minimal JSON string-field extractor: "field":"value". */
    private static String extract(String json, String field) {
        String needle = "\"" + field + "\"";
        int i = json.indexOf(needle);
        if (i < 0) throw new IllegalStateException("field " + field + " not in " + json);
        int colon = json.indexOf(':', i + needle.length());
        int q1 = json.indexOf('"', colon + 1);
        int q2 = json.indexOf('"', q1 + 1);
        return json.substring(q1 + 1, q2);
    }

    private static int[] parseLevels(String csv) {
        String[] parts = csv.split(",");
        int[] out = new int[parts.length];
        for (int i = 0; i < parts.length; i++) out[i] = Integer.parseInt(parts[i].trim());
        return out;
    }

    private static String arg(String[] args, int i, String fallback) {
        return (args.length > i && !args[i].isBlank()) ? args[i] : fallback;
    }
}
