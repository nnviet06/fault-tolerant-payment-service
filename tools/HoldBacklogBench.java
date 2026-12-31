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
 * Measures the hold sweeper after an outage: adds holds while the service is down, starts it
 * and watches the holds. One run per call; bench-holds.sh repeats it.
 *
 *   HoldBacklogBench <jar> <mode> <holds> <wallets> [warmupSec] [measureSec]
 *
 * clear    overdue holds while clients send transfers: how long until none is left
 * backlog  the same, measuring transfers; needs enough holds to last through the window
 * none     holds not overdue: the sweeper has nothing to do, everything else is as in backlog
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
    private static final int RACE_BATCH = 2;
    private static final String NEVER_MS = "2000000000";

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();

    private static final String URL = "jdbc:postgresql://localhost:5432/userdb";
    private static final String USER = "user123"; // the password is the same

    private static volatile int clockLooks;
    private static volatile long clockMovedMs;
    private static volatile long longestPauseMs;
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
        if (!List.of("clear", "backlog", "none", "race").contains(mode)) {
            throw new IllegalArgumentException("unknown mode " + mode);
        }
        System.out.println("config: mode=" + mode + " holds=" + holds + " wallets=" + walletCount
                + " clients=" + ("race".equals(mode) ? 1 : CLIENTS) + " warmupSec=" + warmupSec
                + " measureSec=" + measureSec + " http=1.1");
        serviceLog = Files.createTempFile("hold-backlog-", ".log");
        Runtime.getRuntime().addShutdownHook(new Thread(HoldBacklogBench::killService));
        boolean ok;
        try (Connection connection = DriverManager.getConnection(URL, USER, USER)) {
            db = connection;
            long durable = number("SELECT count(*) FROM pg_settings "
                    + "WHERE name = 'synchronous_commit' AND setting = 'on'");
            require(durable == 1, "synchronous_commit is not on");
            System.out.println("postgres: synchronous_commit=on");
            long deadlocks = deadlocks();
            watchClock();
            List<String> wallets = prepare(jar, holds, walletCount, "none".equals(mode));
            ok = "race".equals(mode) ? race(jar, holds, wallets)
                    : "clear".equals(mode) ? clear(jar, holds, wallets)
                    : throughput(jar, mode, holds, wallets, warmupSec, measureSec);
            killService();
            // a sweep that waits too long for a wallet gives up and starts again a second later
            System.out.println("SWEEPS GIVEN UP " + serviceLogText().lines()
                    .filter(line -> line.contains("hold sweep failed")).count());
            Thread.sleep(2_000); // Postgres publishes its counters with a delay
            // Postgres cancels one side and the retry hides it, so count them
            ok &= check("no deadlock", deadlocks() == deadlocks);
            System.out.println("CLOCK WATCH looks=" + clockLooks + " movedMs=" + clockMovedMs
                    + " longestPauseMs=" + longestPauseMs);
            ok &= check("the database clock did not jump", clockLooks > 5 && clockMovedMs < 1_000);
            ok &= check("the machine did not pause", longestPauseMs < 15_000);
        } catch (Exception e) {
            e.printStackTrace(System.out);
            ok = false;
        } finally {
            killService();
        }
        if (!ok) {
            System.out.println("service log: " + serviceLog.getFileName() + " in the temp directory");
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
        } finally {
            pool.shutdownNow();
        }
        killService();
        // straight into the tables: hundreds of thousands of holds take too long over HTTP
        execute("INSERT INTO holds (id, wallet_id, amount, status, expires_at) "
                + "SELECT gen_random_uuid(), w.id, 1, 'ACTIVE', now() + interval '"
                + (keepValid ? "1 day" : "-1 hour") + "' + i * interval '1 millisecond' "
                + "FROM generate_series(0, " + (holds - 1) + ") i "
                + "JOIN (SELECT id, row_number() OVER () - 1 AS n FROM wallets) w "
                + "ON w.n = i % " + walletCount + " ORDER BY i");
        execute("UPDATE wallets w SET held_amount = h.held FROM (SELECT wallet_id, sum(amount) AS held "
                + "FROM holds GROUP BY wallet_id) h WHERE h.wallet_id = w.id");
        execute("VACUUM ANALYZE");
        require(number("SELECT count(*) FROM holds WHERE status = 'ACTIVE'") == holds,
                "not every hold was created");
        return wallets;
    }

    // ---------- throughput and time to clear ----------

    private static boolean clear(String jar, int holds, List<String> wallets) throws Exception {
        startService(jar, Map.of());
        long started = System.nanoTime();
        long[] clearedMs = new long[1];
        LoadDriver.runLevel(BASE, wallets, CLIENTS, 0, 0, () -> {
            long deadline = System.nanoTime() + Duration.ofMinutes(15).toNanos();
            while (active() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(200);
            }
            clearedMs[0] = (System.nanoTime() - started) / 1_000_000;
        });
        System.out.println("transfers until cleared: committed=" + LoadDriver.LATE_COMMITTED
                + " failed=" + LoadDriver.LATE_FAILED);
        boolean cleared = check("all holds were cleared within 15 minutes", active() == 0);
        if (cleared) {
            System.out.printf("CLEARED holds=%d seconds=%.1f%n", holds, clearedMs[0] / 1e3);
            printTransactions();
        }
        return checkMoney() & cleared
                & check("transfers kept running until the holds were cleared",
                LoadDriver.LATE_COMMITTED.get() > 0 && LoadDriver.LATE_FAILED.get() == 0);
    }

    private static boolean throughput(String jar, String mode, int holds, List<String> wallets,
                                      int warmupSec, int measureSec) throws Exception {
        startService(jar, Map.of());
        long[] leftAtWindowEnd = new long[1];
        long[] inWindow = new long[1];
        LoadDriver.runLevel(BASE, wallets, CLIENTS, warmupSec, measureSec, () -> {
            inWindow[0] = number("SELECT count(*) FROM holds WHERE settled_at > "
                    + "clock_timestamp() - interval '" + measureSec + " seconds'");
            leftAtWindowEnd[0] = active();
        });
        killService();
        System.out.println("holds settled in the window: " + inWindow[0]
                + ", left at its end: " + leftAtWindowEnd[0]);
        if ("none".equals(mode)) {
            return checkMoney() & check("no hold was settled", active() == holds);
        }
        printTransactions();
        return checkMoney()
                & check("holds were settled during the window", inWindow[0] > 0)
                & check("holds were left during the whole window", leftAtWindowEnd[0] > 0);
    }

    /**
     * Expiries with the same settled_at share a transaction. The gap is the time from one start to
     * the next, so it includes the sweeper's rest: the transaction itself is about a quarter of it.
     */
    private static void printTransactions() throws SQLException {
        try (Statement stmt = db.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT count(*), max(holds), round(avg(wallets), 1), max(wallets), "
                        + "round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 1), "
                        + "round(max(ms)::numeric, 1) FROM (SELECT count(*) AS holds, "
                        + "count(DISTINCT wallet_id) AS wallets, extract(epoch FROM "
                        + "lead(settled_at) OVER (ORDER BY settled_at) - settled_at) * 1000 AS ms "
                        + "FROM holds WHERE status = 'EXPIRED' GROUP BY settled_at) t")) {
            rs.next();
            System.out.println("TRANSACTIONS count=" + rs.getString(1) + " maxHolds=" + rs.getString(2)
                    + " meanWallets=" + rs.getString(3) + " maxWallets=" + rs.getString(4)
                    + " medianGapMs=" + rs.getString(5) + " maxGapMs=" + rs.getString(6));
        }
    }

    // ---------- rollback against expiry ----------

    private record Attempt(long startUs, long endUs, int status) {
    }

    /**
     * Before every rollback the client looks up which holds the sweeper takes next and goes for one
     * of them. It wins while the sweeper rests and collides when a batch starts meanwhile.
     */
    private static boolean race(String jar, int holds, List<String> wallets) throws Exception {
        startService(jar, Map.of("SWEEP_BATCH_SIZE", String.valueOf(RACE_BATCH)));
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
                && (target = nextHold(i % RACE_BATCH)) != null; i++) {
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
        // a batch is full unless a rollback took a hold the sweep had already picked; the last batch
        // may be short anyway, and a batch that lost every hold leaves no trace
        long taken = number("SELECT count(*) FROM (SELECT settled_at FROM holds "
                + "WHERE status = 'EXPIRED' AND settled_at < (SELECT max(settled_at) FROM holds "
                + "WHERE status = 'EXPIRED') GROUP BY settled_at HAVING count(*) < " + RACE_BATCH + ") t");
        long request = median(requestUs);
        System.out.printf("CLOCK offsetUs=%d errorUs=%d medianRequestUs=%d%n",
                offsetUs, errorUs, request);
        System.out.printf("RACE holds=%d rollbacksSent=%d sweeperWon=%d clientWon=%d "
                        + "conflictsSweeperWon=%d conflictsClientWon=%d%n",
                holds, rollbacks.size(), sweeperWon, clientWon, conflicts, taken);
        // & not &&: print every check
        boolean valid = check("clock error is below one request", errorUs < request)
                & check("the sweeper won at least 10%", sweeperWon >= holds * MIN_SHARE)
                & check("the client won at least 10%", clientWon >= holds * MIN_SHARE)
                & check("at least " + MIN_CONFLICTS + " conflicts", conflicts + taken >= MIN_CONFLICTS);
        System.out.println(valid ? "RACE VALID" : "RACE INVALID");
        return checkMoney()
                & check("all holds were settled within a minute", active() == 0)
                & check("all " + commits + " commits were refused", refusedCommits == commits)
                & check("every rollback answer matches the hold", wrongAnswers + errors == 0)
                & valid;
    }

    /** The unsettled hold this many places ahead in the sweeper's own order, or the last one. */
    private static String[] nextHold(int ahead) throws SQLException {
        try (Statement stmt = db.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT id, wallet_id FROM holds WHERE status = 'ACTIVE' ORDER BY wallet_id, expires_at LIMIT "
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

    /**
     * Compares the two clocks once a second. The Docker clock can jump by seconds when Windows is
     * out of sync, which breaks transaction times and Postgres timeouts. A long pause between two
     * looks means the machine slept or Postgres hung.
     */
    private static void watchClock() {
        Thread watcher = new Thread(() -> {
            try (Connection own = DriverManager.getConnection(URL, USER, USER);
                 Statement stmt = own.createStatement()) {
                long min = Long.MAX_VALUE;
                long max = Long.MIN_VALUE;
                long last = clientUs();
                while (true) {
                    long before = clientUs();
                    try (ResultSet rs = stmt.executeQuery(NOW_US)) {
                        rs.next();
                        long after = clientUs();
                        longestPauseMs = Math.max(longestPauseMs, (after - last) / 1000);
                        last = after;
                        if (after - before < 100_000) { // a slow answer says nothing about the clock
                            long offset = rs.getLong(1) - (before + after) / 2;
                            min = Math.min(min, offset);
                            max = Math.max(max, offset);
                            clockMovedMs = (max - min) / 1000;
                            clockLooks++;
                        }
                    }
                    Thread.sleep(1_000);
                }
            } catch (Exception e) {
                clockMovedMs = Long.MAX_VALUE; // not watched to the end: do not trust the run
            }
        });
        watcher.setDaemon(true);
        watcher.start();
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
            require(service.isAlive() && System.nanoTime() < deadline, "no start, see " + serviceLog.getFileName());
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

    private static long deadlocks() throws SQLException {
        return number("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()");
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
