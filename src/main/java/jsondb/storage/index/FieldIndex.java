package jsondb.storage.index;

import jsondb.core.model.Document;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageException;

import java.util.List;

/**
 * Per-field LSM index backed by a RocksDB column family.
 * All methods are thread-safe (synchronized at the IndexManager level).
 */
public interface FieldIndex extends AutoCloseable {

    String fieldName();

    /** Returns all document IDs with the exact given field value. */
    List<String> lookup(Object value) throws StorageException;

    /**
     * Returns all document IDs where the field value falls in [{@code from}, {@code to}].
     * Either bound may be {@code null} (meaning unbounded).
     * The returned set may be a superset of the strict-match result; the caller re-filters.
     */
    List<String> range(Object from, Object to) throws StorageException;

    void onInsert(Document doc) throws StorageException, DuplicateKeyException;

    void onUpdate(Document oldDoc, Document newDoc) throws StorageException, DuplicateKeyException;

    void onDelete(Document doc) throws StorageException;

    /** Clears and rebuilds this index from a full document scan. */
    void rebuild(List<Document> allDocuments) throws StorageException;

    @Override
    void close();
}
