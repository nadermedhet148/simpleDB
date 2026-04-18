package jsondb.storage.sqlite;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.core.model.FieldDefinition;
import jsondb.core.model.FieldType;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageBackend;
import jsondb.storage.api.StorageConfig;
import jsondb.storage.api.StorageException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SQLite-backed storage.
 *
 * One {@code .db} file per data directory (resolved as {@code <basePath>/jsondb.db}).
 * Each collection is a separate table. Schemas are stored in a shared {@code _schemas} table.
 *
 * Connection pools are shared across all backends that target the same db file.
 */
public class SQLiteStorageBackend implements StorageBackend {

    private static final ObjectMapper MAPPER    = new ObjectMapper();
    private static final int          POOL_SIZE = 5;

    // ---- Shared pool registry (keyed by resolved db file path) ----
    private static final ConcurrentHashMap<String, ConnectionPool> POOLS      = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, AtomicInteger>  REF_COUNTS = new ConcurrentHashMap<>();

    private String         collectionName;
    private String         dbPath;
    private ConnectionPool pool;
    private volatile boolean open = false;

    // ---- Lifecycle ----

    @Override
    public void open(String collectionName, StorageConfig config) throws StorageException {
        this.collectionName = collectionName;
        this.dbPath         = resolveDbPath(config);

        try {
            Files.createDirectories(Paths.get(config.getBasePath()));
        } catch (IOException e) {
            throw new StorageException("Cannot create data directory: " + config.getBasePath(), e);
        }

        // Get or create shared pool
        try {
            POOLS.computeIfAbsent(dbPath, path -> {
                try { return new ConnectionPool(path, POOL_SIZE); }
                catch (SQLException e) { throw new RuntimeException(e); }
            });
        } catch (RuntimeException e) {
            throw new StorageException("Cannot open SQLite connection pool: " + dbPath, e.getCause());
        }
        REF_COUNTS.computeIfAbsent(dbPath, p -> new AtomicInteger(0)).incrementAndGet();
        this.pool = POOLS.get(dbPath);
        this.open = true;

        try {
            initTables();
        } catch (StorageException | SQLException e) {
            releasePool();
            throw new StorageException("Failed to initialise SQLite tables for: " + collectionName, e);
        }
    }

    @Override
    public void close() throws StorageException {
        releasePool();
    }

    @Override
    public void drop() throws StorageException {
        Connection conn = acquireConn();
        try {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS " + quoted(collectionName));
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "DELETE FROM _schemas WHERE collection = ?")) {
                ps.setString(1, collectionName);
                ps.executeUpdate();
            }
        } catch (SQLException e) {
            throw new StorageException("Failed to drop collection: " + collectionName, e);
        } finally {
            pool.release(conn);
        }
        releasePool();
    }

    // ---- CRUD ----

    @Override
    public void insert(Document document) throws StorageException, DuplicateKeyException {
        String sql = "INSERT INTO " + quoted(collectionName) + " (id, data, version) VALUES (?, ?, ?)";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, document.getId());
            ps.setString(2, document.toJson().toString());
            ps.setLong(3, document.getVersion());
            ps.executeUpdate();
        } catch (SQLException e) {
            if (isDuplicateKey(e)) throw new DuplicateKeyException(document.getId());
            throw new StorageException("Insert failed for id: " + document.getId(), e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public Optional<Document> findById(String id) throws StorageException {
        String sql = "SELECT data FROM " + quoted(collectionName) + " WHERE id = ?";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                return Optional.of(Document.fromJson(MAPPER.readTree(rs.getString(1))));
            }
        } catch (SQLException | IOException e) {
            throw new StorageException("findById failed for id: " + id, e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public List<Document> findAll() throws StorageException {
        String sql = "SELECT data FROM " + quoted(collectionName);
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            List<Document> docs = new ArrayList<>();
            while (rs.next()) {
                docs.add(Document.fromJson(MAPPER.readTree(rs.getString(1))));
            }
            return docs;
        } catch (SQLException | IOException e) {
            throw new StorageException("findAll failed", e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public void update(Document document) throws StorageException {
        String sql = "UPDATE " + quoted(collectionName) + " SET data = ?, version = ? WHERE id = ?";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, document.toJson().toString());
            ps.setLong(2, document.getVersion());
            ps.setString(3, document.getId());
            if (ps.executeUpdate() == 0) {
                throw new StorageException("Document not found for update: " + document.getId());
            }
        } catch (SQLException e) {
            throw new StorageException("Update failed for id: " + document.getId(), e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public void delete(String id) throws StorageException {
        String sql = "DELETE FROM " + quoted(collectionName) + " WHERE id = ?";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new StorageException("Delete failed for id: " + id, e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public void insertBatch(List<Document> docs) throws StorageException, DuplicateKeyException {
        String sql = "INSERT INTO " + quoted(collectionName) + " (id, data, version) VALUES (?, ?, ?)";
        Connection conn = acquireConn();
        try {
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                for (Document doc : docs) {
                    ps.setString(1, doc.getId());
                    ps.setString(2, doc.toJson().toString());
                    ps.setLong(3, doc.getVersion());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            conn.commit();
        } catch (SQLException e) {
            try { conn.rollback(); } catch (SQLException ignored) {}
            if (isDuplicateKey(e)) throw new DuplicateKeyException("batch");
            throw new StorageException("Batch insert failed", e);
        } finally {
            try { conn.setAutoCommit(true); } catch (SQLException ignored) {}
            pool.release(conn);
        }
    }

    // ---- Schema persistence ----

    @Override
    public void saveSchema(CollectionSchema schema) throws StorageException {
        String sql = "INSERT OR REPLACE INTO _schemas (collection, schema_json) VALUES (?, ?)";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, collectionName);
            ps.setString(2, serializeSchema(schema));
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new StorageException("Failed to save schema for: " + collectionName, e);
        } finally {
            pool.release(conn);
        }
    }

    @Override
    public Optional<CollectionSchema> loadSchema() throws StorageException {
        String sql = "SELECT schema_json FROM _schemas WHERE collection = ?";
        Connection conn = acquireConn();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, collectionName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                return Optional.of(deserializeSchema(rs.getString(1)));
            }
        } catch (SQLException | IOException e) {
            throw new StorageException("Failed to load schema for: " + collectionName, e);
        } finally {
            pool.release(conn);
        }
    }

    // ---- Static utility ----

    /**
     * Returns all collection names stored in the _schemas table for the given config.
     * Safe to call before any backends are opened (e.g. during startup).
     */
    public static List<String> listCollections(StorageConfig config) throws StorageException {
        String dbPath = resolveDbPath(config);
        if (!Files.exists(Paths.get(dbPath))) return List.of();

        ConnectionPool existing = POOLS.get(dbPath);
        if (existing != null) {
            Connection conn = null;
            try {
                conn = existing.acquire();
                return queryCollectionNames(conn);
            } catch (SQLException e) {
                throw new StorageException("Failed to list SQLite collections", e);
            } finally {
                if (conn != null) existing.release(conn);
            }
        }

        // No pool open yet — use a one-shot connection
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath)) {
            return queryCollectionNames(conn);
        } catch (SQLException e) {
            throw new StorageException("Failed to list SQLite collections", e);
        }
    }

    // ---- Helpers ----

    private void initTables() throws StorageException, SQLException {
        Connection conn = acquireConn();
        try (Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE IF NOT EXISTS _schemas (
                    collection  TEXT PRIMARY KEY,
                    schema_json TEXT NOT NULL
                )
                """);
            st.execute("""
                CREATE TABLE IF NOT EXISTS %s (
                    id      TEXT    PRIMARY KEY,
                    data    TEXT    NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1
                )
                """.formatted(quoted(collectionName)));
        } finally {
            pool.release(conn);
        }
    }

    private Connection acquireConn() throws StorageException {
        try {
            return pool.acquire();
        } catch (SQLException e) {
            throw new StorageException("Failed to acquire DB connection", e);
        }
    }

    private void releasePool() {
        if (!open) return;
        open = false;
        AtomicInteger refs = REF_COUNTS.get(dbPath);
        if (refs != null && refs.decrementAndGet() == 0) {
            ConnectionPool p = POOLS.remove(dbPath);
            REF_COUNTS.remove(dbPath);
            if (p != null) p.close();
        }
    }

    private static String resolveDbPath(StorageConfig config) {
        return config.getBasePath() + "/jsondb.db";
    }

    /** Wraps a SQL identifier in double quotes (SQL-standard escaping). */
    private static String quoted(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private static boolean isDuplicateKey(SQLException e) {
        String msg = e.getMessage();
        return msg != null && msg.contains("UNIQUE constraint failed");
    }

    private static List<String> queryCollectionNames(Connection conn) throws SQLException {
        // Guard: _schemas table may not exist on a fresh db
        DatabaseMetaData meta = conn.getMetaData();
        try (ResultSet tables = meta.getTables(null, null, "_schemas", null)) {
            if (!tables.next()) return List.of();
        }
        List<String> names = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT collection FROM _schemas")) {
            while (rs.next()) names.add(rs.getString(1));
        }
        return names;
    }

    private String serializeSchema(CollectionSchema schema) throws StorageException {
        try {
            ObjectNode node = MAPPER.createObjectNode();
            node.put("collectionName", schema.getCollectionName());
            node.put("strict", schema.isStrict());
            ObjectNode fieldsNode = node.putObject("fields");
            schema.getFields().forEach((name, def) -> {
                ObjectNode fn = fieldsNode.putObject(name);
                fn.put("type",     def.getType().name().toLowerCase());
                fn.put("required", def.isRequired());
                fn.put("unique",   def.isUnique());
                fn.put("indexed",  def.isIndexed());
            });
            return node.toString();
        } catch (Exception e) {
            throw new StorageException("Failed to serialize schema", e);
        }
    }

    private CollectionSchema deserializeSchema(String json) throws IOException {
        JsonNode node   = MAPPER.readTree(json);
        String name     = node.get("collectionName").asText();
        boolean strict  = node.get("strict").asBoolean(false);
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();
        node.get("fields").fields().forEachRemaining(entry -> {
            JsonNode fd   = entry.getValue();
            FieldType type = FieldType.valueOf(fd.get("type").asText().toUpperCase());
            boolean req   = fd.get("required").asBoolean(false);
            boolean uniq  = fd.get("unique").asBoolean(false);
            boolean idx   = fd.path("indexed").asBoolean(false);
            fields.put(entry.getKey(), new FieldDefinition(type, req, uniq, idx));
        });
        return new CollectionSchema(name, fields, strict);
    }
}
