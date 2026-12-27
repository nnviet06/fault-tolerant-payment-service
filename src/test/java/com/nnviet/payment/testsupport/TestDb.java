package com.nnviet.payment.testsupport;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * JDBC helpers for DB-backed tests. Tests skip when Postgres is down, unless REQUIRE_DB=true (CI):
 * then it fails, so CI cannot pass while testing nothing.
 */
public final class TestDb {

    public static final String URL = "jdbc:postgresql://localhost:5432/userdb";
    public static final String USER = "user123";
    public static final String PASSWORD = "user123";

    public static final String SKIP_MESSAGE =
            "requires the docker-compose Postgres (run: docker compose up -d)";

    private TestDb() {
    }

    public static Connection open() throws SQLException {
        return DriverManager.getConnection(URL, USER, PASSWORD);
    }

    /** Another database on the same server. */
    public static Connection open(String database) throws SQLException {
        return DriverManager.getConnection(
                URL.replace("/userdb", "/" + database), USER, PASSWORD);
    }

    /** True when REQUIRE_DB=true: missing infrastructure must fail, not skip. */
    public static boolean required() {
        return "true".equalsIgnoreCase(System.getenv("REQUIRE_DB"));
    }

    public static boolean available() {
        try (Connection ignored = open()) {
            return true;
        } catch (SQLException e) {
            if (required()) {
                throw new IllegalStateException(
                        "REQUIRE_DB=true but Postgres is unreachable at " + URL, e);
            }
            return false;
        }
    }

    public static void ensureSchema() throws Exception {
        String ddl;
        try (InputStream in = TestDb.class.getResourceAsStream("/schema.sql")) {
            if (in == null) {
                throw new IllegalStateException("schema.sql not on test classpath");
            }
            ddl = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try (Connection conn = open(); Statement stmt = conn.createStatement()) {
            stmt.execute(ddl);
        }
    }

    /** Pool on the test database; a short connection timeout, so running out is quick to test. */
    public static HikariDataSource pool(int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(URL);
        config.setUsername(USER);
        config.setPassword(PASSWORD);
        config.setMaximumPoolSize(size);
        config.setConnectionTimeout(250);
        return new HikariDataSource(config);
    }

    /** First column of the first row, as a number. */
    public static long queryLong(String sql) {
        try (Connection conn = open(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public static void truncateAll() throws SQLException {
        try (Connection conn = open(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE idempotency_keys, outbox, ledger_entries, holds, wallets CASCADE");
        }
    }
}
