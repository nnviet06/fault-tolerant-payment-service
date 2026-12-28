import java.io.File;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Measures the hold sweeper after an outage: creates holds with the sweeper off, kills the
 * service, starts it again and watches the holds. One run per call; bench-holds.sh repeats it.
 *
 *   HoldBacklogBench <jar> <mode> <holds> <wallets> [warmupSec] [measureSec]
 *
 * none     holds not overdue: the sweeper has nothing to do, everything else is the same
 * backlog  holds overdue, default sweeper: up to 100 holds per sweep, at most one sweep a second
 * fast     holds overdue, 1000 holds per sweep: how fast the sweeper can go
 * race     no transfers; one client keeps rolling back the holds the sweeper is about to expire
 *
 * Empties Postgres and Redis first. The service runs on the Java that runs this class.
 */
public final class HoldBacklogBench {

    private static final int PORT = 8080;
    private static final String BASE = "http://localhost:" + PORT;
    private static final int CLIENTS = 32;
    private static final int MIN_CONFLICTS = 100;
    private static final double MIN_SHARE = 0.10;
    private static final String NEVER_MS = "2000000000";

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();

    private static Connection db;
    private static volatile Process service;
    private static Path serviceLog;

    public static void main(String[] args) throws Exception {
        String jar = args[0];
        String mode = args[1];
        int holds = Integer.parseInt(args[2]);
        int walletCount = Integer.parseInt(args[3]);
        int warmupSec = args.length > 4 ? Integer.parseInt(args[4]) : 10;
        int measureSec = args.length > 5 ? Integer.parseInt(args[5]) : 60;
        if (!List.of("none", "backlog", "fast", "race").contains(mode)) {
            throw new IllegalArgumentException("unknown mode " + mode);
        }
        System.out.println("config: mode=" + mode + " holds=" + holds + " wallets=" + walletCount
                + " clients=" + ("race".equals(mode) ? 1 : CLIENTS) + " warmupSec=" + warmupSec
                + " measureSec=" + measureSec + " http=1.1");
        serviceLog = Files.createTempFile("hold-backlog-", ".log");
        Runtime.getRuntime().addShutdownHook(new Thread(HoldBacklogBench::killService));
        boolean ok;
        try (Connection connection = DriverManager.getConnection(
                "jdbc:postgresql://localhost:5432/userdb", "user123", "user123")) {
            db = connection;
            long durable = number("SELECT count(*) FROM pg_settings "
                    + "WHERE name = 'synchronous_commit' AND setting = 'on'");
            require(durable == 1, "synchronous_commit is not on");
            System.out.println("postgres: synchronous_commit=on");
            List<String> wallets = prepare(jar, holds, walletCount, "none".equals(mode));
            ok = "race".equals(mode) ? race(jar, holds, wallets)
                    : throughput(jar, mode, holds, wallets, warmupSec, measureSec);
        } catch (Exception e) {
            e.printStackTrace(System.out);
            ok = false;
        } finally {
            killService();
        }
        if (!ok) {
            System.out.println("service log: " + serviceLog);
            serviceLogText().lines().filter(line -> line.matches(".*(WARN|ERROR).*"))
                    .limit(10).forEach(System.out::println);
        }
        System.out.println(ok ? "RUN OK" : "RUN FAILED");
        System.exit(ok ? 0 : 1);
    }

    // ---------- setup ----------

    private static List<String> prepare(String jar, int holds, int walletCount, boolean keepValid)
            throws Exception {
        startService(jar, Map.of("SWEEP_INTERVAL_MS", NEVER_MS));
        execute("TRUNCATE idempotency_keys, outbox, ledger_entries, holds, wallets CASCADE");
        flushRedis();
        List<String> wallets = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(CLIENTS);
        try {
            List<Future<String>> created = new ArrayList<>();
            for (int i = 0; i < walletCount; i++) {
                String owner = "load-" + i;
                created.add(pool.submit(() -> {
                    String id = LoadDriver.createWallet(BASE, owner);
                    LoadDriver.deposit(BASE, id, 1_000_000_000_000L, UUID.randomUUID().toString());
                    return id;
                }));
            }
            for (Future<String> wallet : created) {
                wallets.add(wallet.get());
            }
            List<Future<Integer>> placed = new ArrayList<>();
            for (int i = 0; i < holds; i++) {
                String body = "{\"walletId\":\"" + wallets.get(i % walletCount)
                        + "\",\"amount\":1,\"ttlSeconds\":" + (keepValid ? 86_400 : 1) + "}";
                placed.add(pool.submit(() -> post("/holds", body)));
            }
            for (Future<Integer> hold : placed) {
                require(hold.get() == 201, "a hold was not created");
            }
        } finally {
            pool.shutdownNow();
        }
        while (!keepValid && number("SELECT count(*) FROM holds WHERE expires_at > now()") > 0) {
            Thread.sleep(100);
        }
        killService();
        require(number("SELECT count(*) FROM holds WHERE status = 'ACTIVE'") == holds,
                "holds were settled too early");
        return wallets;
    }

    // ---------- throughput and time to clear ----------

    private static boolean throughput(String jar, String mode, int holds, List<String> wallets,
                                      int warmupSec, int measureSec) throws Exception {
        startService(jar, "fast".equals(mode) ? Map.of("SWEEP_BATCH_SIZE", "1000") : Map.of());
        long restartedUs = number(NOW_US);
        long[] leftAtWindowEnd = new long[1];
        LoadDriver.runLevel(BASE, wallets, CLIENTS, warmupSec, measureSec, () -> {
            leftAtWindowEnd[0] = active();
            long deadline = System.nanoTime() + Duration.ofMinutes(15).toNanos();
            while (!"none".equals(mode) && active() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(500);
            }
        });
        System.out.println("holds left at the end of the window: " + leftAtWindowEnd[0]);
        boolean ok = checkMoney(); // first: a double settle can break the sweep numbers
        if ("none".equals(mode)) {
            return check("no hold was settled", active() == holds) & ok;
        }
        System.out.println("transfers after the window: committed=" + LoadDriver.LATE_COMMITTED
                + " failed=" + LoadDriver.LATE_FAILED);
        boolean cleared = check("all holds were cleared within 15 minutes", active() == 0);
        ok &= cleared
                & check("holds were left during the whole window", leftAtWindowEnd[0] > 0)
                & check("transfers kept running until the holds were cleared",
                LoadDriver.LATE_COMMITTED.get() > 0 && LoadDriver.LATE_FAILED.get() == 0);
        if (cleared) {
            printSweeps(restartedUs, holds);
        }
        return ok;
    }

    /** settled_at is when the expiry's transaction began, so a sweep is slightly longer than shown. */
    private static void printSweeps(long restartedUs, int holds) throws Exception {
        List<Long> settled = numbers("SELECT " + us("settled_at")
                + " FROM holds WHERE status = 'EXPIRED' ORDER BY settled_at");
        List<Long> startsUs = new ArrayList<>();
        List<Long> tookMs = new ArrayList<>();
        int from = 0;
        for (int size : sweepSizes()) {
            startsUs.add(settled.get(from));
            tookMs.add((settled.get(from + size - 1) - settled.get(from)) / 1000);
            from += size;
        }
        require(from == holds, "sweeps in the log cover " + from + " holds");
        long first = settled.get(0);
        long last = settled.get(holds - 1);
        long ticks = Math.round((startsUs.get(startsUs.size() - 1) - first) / 1e6);
        System.out.printf("CLEARED holds=%d seconds=%.1f%n", holds, (last - restartedUs) / 1e6);
        System.out.printf("SWEEPS count=%d medianMs=%d maxMs=%d over1s=%d skippedTicks=%d%n",
                tookMs.size(), median(tookMs), tookMs.stream().mapToLong(t -> t).max().orElse(0),
                tookMs.stream().filter(t -> t > 1000).count(), ticks - (tookMs.size() - 1));
        System.out.printf("SPEED holdsPerSecond=%.1f whileSweeping=%.1f%n",
                holds / ((last - first) / 1e6),
                holds / (tookMs.stream().mapToLong(t -> t).sum() / 1e3));
        System.out.println("sweep times in ms: " + tookMs);
    }

    private static List<Integer> sweepSizes() throws Exception {
        List<Integer> sizes = new ArrayList<>();
        Matcher line = Pattern.compile("- expired (\\d+) hold").matcher(serviceLogText());
        while (line.find()) {
            sizes.add(Integer.parseInt(line.group(1)));
        }
        return sizes;
    }

    // ---------- rollback against expiry ----------

    private record Attempt(long startUs, long endUs, int status) {
    }

    /**
     * Before every rollback the client looks up where the sweeper is. Aiming one hold ahead
     * collides most often; every fourth rollback aims three ahead, so the client wins some too.
     */
    private static boolean race(String jar, int holds, List<String> wallets) throws Exception {
        startService(jar, Map.of("SWEEP_BATCH_SIZE", String.valueOf(holds)));
        Clock before = Clock.measure();
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        while (active() == holds) {
            require(System.nanoTime() < deadline, "the sweeper did not start");
            Thread.sleep(1); // the first sweep starts one second after the service
        }
        Map<String, Attempt> rollbacks = new HashMap<>();
        int commits = 0;
        int refusedCommits = 0;
        int errors = 0;
        String[] target;
        for (int i = 0; System.nanoTime() < deadline
                && (target = nextHold(i % 4 == 0 ? 3 : 1)) != null; i++) {
            if (i % 20 == 0) {
                String other = wallets.get(0).equals(target[1]) ? wallets.get(1) : wallets.get(0);
                commits++;
                refusedCommits += post("/holds/" + target[0] + "/commit",
                        "{\"destinationWalletId\":\"" + other + "\"}") == 409 ? 1 : 0;
                continue;
            }
            long start = clientUs();
            int status = post("/holds/" + target[0] + "/rollback", "");
            rollbacks.put(target[0], new Attempt(start, clientUs(), status));
            errors += status == 200 || status == 409 ? 0 : 1;
        }
        Clock after = Clock.measure();

        long offsetUs = (before.offsetUs + after.offsetUs) / 2;
        long errorUs = Math.max(before.errorUs, after.errorUs)
                + Math.abs(after.offsetUs - before.offsetUs) / 2;
        List<Long> requestUs = new ArrayList<>();
        rollbacks.values().forEach(a -> requestUs.add(a.endUs - a.startUs));
        int sweeperWon = 0;
        int clientWon = 0;
        int conflicts = 0;
        int wrongAnswers = 0;
        try (Statement stmt = db.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT id, status, " + us("settled_at") + " FROM holds")) {
            while (rs.next()) {
                boolean expired = "EXPIRED".equals(rs.getString(2));
                long settledUs = rs.getLong(3) - offsetUs;
                sweeperWon += expired ? 1 : 0;
                clientWon += "ROLLED_BACK".equals(rs.getString(2)) ? 1 : 0;
                Attempt attempt = rollbacks.get(rs.getString(1));
                if (attempt == null) {
                    continue; // the client did not try this one
                }
                wrongAnswers += attempt.status != (expired ? 409 : 200) ? 1 : 0;
                // the expiry began while the rollback of the same hold was running, and won
                if (expired && settledUs - errorUs >= attempt.startUs
                        && settledUs + errorUs <= attempt.endUs) {
                    conflicts++;
                }
            }
        }
        long request = median(requestUs);
        System.out.printf("CLOCK offsetUs=%d errorUs=%d medianRequestUs=%d%n",
                offsetUs, errorUs, request);
        System.out.printf("RACE holds=%d rollbacksSent=%d sweeperWon=%d clientWon=%d conflicts=%d%n",
                holds, rollbacks.size(), sweeperWon, clientWon, conflicts);
        // & not &&: print every check
        boolean valid = check("clock error is below one request", errorUs < request)
                & check("the sweeper won at least 10%", sweeperWon >= holds * MIN_SHARE)
                & check("the client won at least 10%", clientWon >= holds * MIN_SHARE)
                & check("at least " + MIN_CONFLICTS + " conflicts", conflicts >= MIN_CONFLICTS);
        System.out.println(valid ? "RACE VALID" : "RACE INVALID");
        return checkMoney()
                & check("all holds were settled within a minute", active() == 0)
                & check("all " + commits + " commits were refused", refusedCommits == commits)
                & check("every rollback answer matches the hold", wrongAnswers + errors == 0)
                & valid;
    }

    /** The unsettled hold this many places ahead of the sweeper, or the last one. */
    private static String[] nextHold(int ahead) throws SQLException {
        try (Statement stmt = db.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT id, wallet_id FROM holds WHERE status = 'ACTIVE' ORDER BY expires_at LIMIT "
                        + (ahead + 1))) {
            String[] hold = null;
            while (rs.next()) {
                hold = new String[]{rs.getString(1), rs.getString(2)};
            }
            return hold;
        }
    }

    /** Postgres clock minus client clock, from the fastest of 200 round trips. */
    private record Clock(long offsetUs, long errorUs) {

        static Clock measure() throws Exception {
            Clock best = new Clock(0, Long.MAX_VALUE);
            for (int i = 0; i < 200; i++) {
                long start = clientUs();
                long server = number(NOW_US);
                long end = clientUs();
                long error = (end - start + 1) / 2;
                if (error < best.errorUs) {
                    best = new Clock(server - (start + end) / 2, error);
                }
            }
            return best;
        }
    }

    // nanoTime, so a clock adjustment during the run cannot move it
    private static long clientUs() {
        return System.nanoTime() / 1000;
    }

    // ---------- checks ----------

    private static boolean checkMoney() throws Exception {
        String settledEvents = "SELECT payload->>'holdId' AS id, event_type AS type "
                + "FROM outbox WHERE event_type IN "
                + "('hold.expired', 'hold.rolled_back', 'hold.committed')";
        long twice = number("SELECT count(*) FROM (SELECT id FROM ("
                + settledEvents + ") e GROUP BY id HAVING count(*) > 1) t");
        System.out.println("SETTLED TWICE " + twice);
        return check("no hold was settled twice", twice == 0)
                & check("every settled hold has its event and no other hold has one",
                number("SELECT count(*) FROM holds h "
                + "LEFT JOIN (" + settledEvents + ") e ON e.id = h.id::text "
                + "WHERE e.type IS DISTINCT FROM CASE h.status WHEN 'EXPIRED' THEN 'hold.expired' "
                + "WHEN 'ROLLED_BACK' THEN 'hold.rolled_back' "
                + "WHEN 'COMMITTED' THEN 'hold.committed' END") == 0)
                & check("held money matches the active holds", number("SELECT count(*) FROM wallets w "
                + "LEFT JOIN (SELECT wallet_id, sum(amount) AS held FROM holds "
                + "WHERE status = 'ACTIVE' GROUP BY 1) h ON h.wallet_id = w.id "
                + "WHERE w.held_amount <> coalesce(h.held, 0)") == 0)
                & check("balances match the ledger", number("SELECT count(*) FROM wallets w LEFT JOIN "
                + "(SELECT wallet_id, sum(amount) AS total FROM ("
                + "SELECT credit_wallet_id AS wallet_id, amount FROM ledger_entries UNION ALL "
                + "SELECT debit_wallet_id, -amount FROM ledger_entries) m GROUP BY 1) l "
                + "ON l.wallet_id = w.id WHERE w.balance <> coalesce(l.total, 0)") == 0);
    }

    private static boolean check(String what, boolean ok) {
        System.out.println((ok ? "CHECK ok      " : "CHECK FAILED  ") + what);
        return ok;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    // ---------- service ----------

    private static final Set<String> KEPT_ENV =
            Set.of("PATH", "SYSTEMROOT", "TEMP", "TMP", "USERPROFILE", "HOME", "LANG");

    private static void startService(String jar, Map<String, String> env) throws Exception {
        require(!portInUse(), "port " + PORT + " is in use; stop that program first");
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        ProcessBuilder builder = new ProcessBuilder(java, "-jar", jar);
        // a setting left in this shell must not reach the service
        builder.environment().keySet().removeIf(name -> !KEPT_ENV.contains(name.toUpperCase()));
        builder.environment().putAll(env);
        builder.environment().put("HTTP_PORT", String.valueOf(PORT));
        builder.redirectErrorStream(true).redirectOutput(serviceLog.toFile()); // only the last start
        service = builder.start();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!healthy() || !serviceLogText().contains("relay every")) {
            require(service.isAlive() && System.nanoTime() < deadline, "no start, see " + serviceLog);
            Thread.sleep(50);
        }
        Matcher line = Pattern.compile("using (Java \\S+)|relay every .*")
                .matcher(serviceLogText());
        while (line.find()) {
            System.out.println("service: " + line.group());
        }
    }

    /** Latin-1 accepts every byte, so an odd character in the log cannot fail the run. */
    private static String serviceLogText() throws java.io.IOException {
        return Files.readString(serviceLog, StandardCharsets.ISO_8859_1);
    }

    private static boolean healthy() throws InterruptedException {
        try {
            return HTTP.send(HttpRequest.newBuilder(URI.create(BASE + "/health"))
                            .timeout(Duration.ofSeconds(1)).build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
        } catch (java.io.IOException notYet) {
            return false;
        }
    }

    private static void killService() {
        if (service == null) {
            return;
        }
        service.destroyForcibly().onExit().join();
        try {
            // Windows may accept connections for a moment after the process is gone
            for (int i = 0; i < 200 && portInUse(); i++) {
                Thread.sleep(50);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean portInUse() {
        try (Socket socket = new Socket("localhost", PORT)) {
            return socket.isConnected();
        } catch (java.io.IOException refused) {
            return false;
        }
    }

    private static int post(String path, String body) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(BASE + path))
                        .timeout(Duration.ofSeconds(30))
                        .header("content-type", "application/json")
                        .header("Idempotency-Key", UUID.randomUUID().toString())
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    private static void flushRedis() throws Exception {
        try (Socket redis = new Socket("localhost", 6379)) {
            redis.setSoTimeout(10_000);
            redis.getOutputStream().write("FLUSHALL\r\n".getBytes(StandardCharsets.US_ASCII));
            require(redis.getInputStream().read() == '+', "FLUSHALL failed");
        }
    }

    // ---------- database ----------

    private static final String NOW_US = "SELECT " + us("clock_timestamp()");

    private static String us(String timestamp) {
        return "(extract(epoch FROM " + timestamp + ") * 1000000)::bigint";
    }

    private static long active() throws SQLException {
        return number("SELECT count(*) FROM holds WHERE status = 'ACTIVE'");
    }

    private static void execute(String sql) throws SQLException {
        try (Statement stmt = db.createStatement()) {
            stmt.execute(sql);
        }
    }

    private static long number(String sql) throws SQLException {
        return numbers(sql).get(0);
    }

    private static List<Long> numbers(String sql) throws SQLException {
        List<Long> result = new ArrayList<>();
        try (Statement stmt = db.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                result.add(rs.getLong(1));
            }
        }
        return result;
    }

    private static long median(List<Long> values) {
        long[] sorted = values.stream().mapToLong(v -> v).toArray();
        Arrays.sort(sorted);
        int middle = sorted.length / 2;
        return sorted.length % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }
}
