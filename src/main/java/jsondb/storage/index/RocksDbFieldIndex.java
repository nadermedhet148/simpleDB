package jsondb.storage.index;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jsondb.core.model.Document;
import jsondb.core.model.FieldType;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageException;
import org.rocksdb.*;

import java.util.*;

/**
 * LSM-tree field index backed by a single RocksDB column family.
 *
 * Key   = TypedKeyEncoder.encode(fieldType, fieldValue)
 * Value = sorted JSON array of document IDs: ["id1", "id2", ...]
 *
 * For {@code unique} fields the array has at most one entry.
 */
public class RocksDbFieldIndex implements FieldIndex {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<List<String>> ID_LIST_TYPE = new TypeReference<>() {};

    private final RocksDB             db;
    private final ColumnFamilyHandle  cfHandle;
    private final String              name;
    private final FieldType           fieldType;
    private final boolean             unique;

    public RocksDbFieldIndex(RocksDB db, ColumnFamilyHandle cfHandle,
                             String fieldName, FieldType fieldType, boolean unique) {
        this.db        = db;
        this.cfHandle  = cfHandle;
        this.name      = fieldName;
        this.fieldType = fieldType;
        this.unique    = unique;
    }

    @Override
    public String fieldName() { return name; }

    // ---- Lookups ----

    @Override
    public List<String> lookup(Object value) throws StorageException {
        byte[] key = TypedKeyEncoder.encode(fieldType, value);
        try {
            byte[] raw = db.get(cfHandle, key);
            return raw == null ? List.of() : deserialize(raw);
        } catch (RocksDBException e) {
            throw new StorageException("Lookup failed on field " + name, e);
        }
    }

    @Override
    public List<String> range(Object from, Object to) throws StorageException {
        byte[] fromKey = from != null ? TypedKeyEncoder.encode(fieldType, from) : null;
        byte[] toKey   = to   != null ? TypedKeyEncoder.encode(fieldType, to)   : null;

        List<String> ids = new ArrayList<>();
        try (RocksIterator iter = db.newIterator(cfHandle)) {
            if (fromKey != null) iter.seek(fromKey);
            else                 iter.seekToFirst();

            while (iter.isValid()) {
                byte[] k = iter.key();
                if (toKey != null && compareBytes(k, toKey) > 0) break;
                ids.addAll(deserialize(iter.value()));
                iter.next();
            }
        } catch (Exception e) {
            throw new StorageException("Range scan failed on field " + name, e);
        }
        return ids;
    }

    // ---- Write hooks ----

    @Override
    public void onInsert(Document doc) throws StorageException, DuplicateKeyException {
        JsonNode node = doc.get(name);
        if (node == null || node.isNull()) return;

        Object   value = TypedKeyEncoder.jsonToObject(fieldType, node);
        byte[]   key   = TypedKeyEncoder.encode(fieldType, value);
        try {
            List<String> ids = getOrEmpty(key);
            if (unique && !ids.isEmpty()) {
                throw new DuplicateKeyException(
                        "Unique constraint violated on field '" + name + "' value '" + node.asText() + "'");
            }
            if (!ids.contains(doc.getId())) {
                ids.add(doc.getId());
                Collections.sort(ids);
                db.put(cfHandle, key, serialize(ids));
            }
        } catch (DuplicateKeyException e) {
            throw e;
        } catch (Exception e) {
            throw new StorageException("onInsert failed for field " + name, e);
        }
    }

    @Override
    public void onUpdate(Document oldDoc, Document newDoc) throws StorageException, DuplicateKeyException {
        JsonNode oldVal = oldDoc.get(name);
        JsonNode newVal = newDoc.get(name);

        // Only do work if the field value actually changed
        String oldText = (oldVal == null || oldVal.isNull()) ? null : oldVal.asText();
        String newText = (newVal == null || newVal.isNull()) ? null : newVal.asText();
        if (Objects.equals(oldText, newText)) return;

        onDelete(oldDoc);
        onInsert(newDoc);
    }

    @Override
    public void onDelete(Document doc) throws StorageException {
        JsonNode node = doc.get(name);
        if (node == null || node.isNull()) return;

        Object value = TypedKeyEncoder.jsonToObject(fieldType, node);
        byte[] key   = TypedKeyEncoder.encode(fieldType, value);
        try {
            List<String> ids = new ArrayList<>(getOrEmpty(key));
            ids.remove(doc.getId());
            if (ids.isEmpty()) {
                db.delete(cfHandle, key);
            } else {
                db.put(cfHandle, key, serialize(ids));
            }
        } catch (Exception e) {
            throw new StorageException("onDelete failed for field " + name, e);
        }
    }

    @Override
    public void rebuild(List<Document> allDocuments) throws StorageException {
        // Clear all entries in this column family
        try {
            List<byte[]> keys = new ArrayList<>();
            try (RocksIterator iter = db.newIterator(cfHandle)) {
                for (iter.seekToFirst(); iter.isValid(); iter.next()) {
                    keys.add(iter.key().clone());
                }
            }
            try (WriteBatch batch = new WriteBatch()) {
                for (byte[] k : keys) batch.delete(cfHandle, k);
                db.write(new WriteOptions(), batch);
            }
        } catch (RocksDBException e) {
            throw new StorageException("rebuild clear failed for field " + name, e);
        }

        // Re-index all documents (ignore duplicate key during rebuild — last write wins)
        for (Document doc : allDocuments) {
            try { onInsert(doc); }
            catch (DuplicateKeyException ignored) { /* schema may have violated before uniqueness was enforced */ }
        }
    }

    @Override
    public void close() { /* cfHandle lifecycle is managed by IndexManager */ }

    // ---- helpers ----

    private List<String> getOrEmpty(byte[] key) throws RocksDBException {
        byte[] raw = db.get(cfHandle, key);
        return raw == null ? new ArrayList<>() : new ArrayList<>(deserialize(raw));
    }

    private static byte[] serialize(List<String> ids) throws Exception {
        return MAPPER.writeValueAsBytes(ids);
    }

    private static List<String> deserialize(byte[] raw) {
        try {
            return MAPPER.readValue(raw, ID_LIST_TYPE);
        } catch (Exception e) {
            return new ArrayList<>();
        }
    }

    /** Unsigned byte-array comparison (for range scan boundary check). */
    private static int compareBytes(byte[] a, byte[] b) {
        int len = Math.min(a.length, b.length);
        for (int i = 0; i < len; i++) {
            int diff = Byte.toUnsignedInt(a[i]) - Byte.toUnsignedInt(b[i]);
            if (diff != 0) return diff;
        }
        return Integer.compare(a.length, b.length);
    }
}
