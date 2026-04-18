package jsondb.storage.api;

import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.storage.index.IndexManager;
import jsondb.storage.wal.WalEntry;

import java.util.List;
import java.util.Optional;

/**
 * Dumb key-value store for documents. All filtering, sorting, and projection
 * happen above this layer in the query executor.
 */
public interface StorageBackend extends AutoCloseable {

    void open(String collectionName, StorageConfig config) throws StorageException;

    @Override
    void close() throws StorageException;

    void drop() throws StorageException;

    // ---- CRUD ----

    void insert(Document document) throws StorageException, DuplicateKeyException;

    Optional<Document> findById(String id) throws StorageException;

    /** Full scan — returns every document in the collection. */
    List<Document> findAll() throws StorageException;

    /** Replace the document with the same id. */
    void update(Document document) throws StorageException;

    void delete(String id) throws StorageException;

    // ---- Schema persistence ----

    void saveSchema(CollectionSchema schema) throws StorageException;

    Optional<CollectionSchema> loadSchema() throws StorageException;

    // ---- Optional bulk insert ----

    default void insertBatch(List<Document> docs) throws StorageException, DuplicateKeyException {
        for (Document d : docs) insert(d);
    }

    // ---- Index access ----

    /**
     * Returns the {@link IndexManager} for this backend, or {@code null} if this backend
     * manages indexes internally (e.g. SQLite) or does not support field indexes.
     */
    default IndexManager getIndexManager() { return null; }

    // ---- WAL / replication feed (Phase 4) ----

    /**
     * Returns the highest committed LSN on this backend.
     * Default: {@code -1} — no WAL (e.g. SQLite backend).
     */
    default long lastCommittedLsn() { return -1L; }

    /**
     * Returns all committed WAL entries with {@code LSN > fromLsn}.
     * Default: empty list — no WAL (e.g. SQLite backend).
     */
    default List<WalEntry> committedEntriesSince(long fromLsn) { return List.of(); }

    /**
     * Performs a WAL checkpoint if supported.
     * Truncates the log and commits in-memory state to data files.
     */
    default void checkpoint() throws StorageException { /* no-op */ }

    /**
     * Returns storage-specific metrics (e.g. WAL size, last LSN).
     */
    default java.util.Map<String, Object> getMetrics() { return java.util.Collections.emptyMap(); }
}
