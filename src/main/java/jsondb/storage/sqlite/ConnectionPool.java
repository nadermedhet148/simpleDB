package jsondb.storage.sqlite;

import java.sql.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Simple fixed-size blocking connection pool for SQLite.
 * All connections target the same database file and have WAL mode enabled.
 */
public class ConnectionPool implements AutoCloseable {

    private final BlockingQueue<Connection> pool;
    private final String dbPath;

    public ConnectionPool(String dbPath, int size) throws SQLException {
        this.dbPath = dbPath;
        this.pool   = new ArrayBlockingQueue<>(size);
        for (int i = 0; i < size; i++) {
            pool.add(newConnection());
        }
    }

    /** Blocks until a connection is available. */
    public Connection acquire() throws SQLException {
        try {
            return pool.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while waiting for a DB connection");
        }
    }

    public void release(Connection conn) {
        if (conn != null) pool.offer(conn);
    }

    @Override
    public void close() {
        Connection conn;
        while ((conn = pool.poll()) != null) {
            try { conn.close(); } catch (SQLException ignored) {}
        }
    }

    // ---- helpers ----

    private Connection newConnection() throws SQLException {
        Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");
            st.execute("PRAGMA synchronous=NORMAL");
            st.execute("PRAGMA foreign_keys=ON");
        }
        return conn;
    }
}
