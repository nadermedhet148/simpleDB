package jsondb.core.engine;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.storage.api.StorageBackend;
import jsondb.storage.api.StorageException;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory hash index for unique fields.
 * Reduces full-scan cost for lookups by id or other unique fields.
 */
public class CollectionIndex {

    private final String              fieldName;
    private final Map<String, String> hashIndex = new ConcurrentHashMap<>();

    public CollectionIndex(String fieldName) {
        this.fieldName = fieldName;
    }

    public String getFieldName() {
        return fieldName;
    }

    /** Built on startup by scanning all documents. */
    public void build(StorageBackend storage) throws StorageException {
        hashIndex.clear();
        for (Document doc : storage.findAll()) {
            onInsert(doc);
        }
    }

    /** Maintained on every insert. */
    public void onInsert(Document doc) {
        String value = extractValue(doc);
        if (value != null) {
            hashIndex.put(value, doc.getId());
        }
    }

    /** Maintained on every update. */
    public void onUpdate(Document oldDoc, Document newDoc) {
        String oldVal = extractValue(oldDoc);
        String newVal = extractValue(newDoc);

        if (oldVal != null) hashIndex.remove(oldVal);
        if (newVal != null) hashIndex.put(newVal, newDoc.getId());
    }

    /** Maintained on every delete. */
    public void onDelete(Document doc) {
        String value = extractValue(doc);
        if (value != null) {
            hashIndex.remove(value);
        }
    }

    /** Returns the document id for the given field value. */
    public Optional<String> lookup(String fieldValue) {
        return Optional.ofNullable(hashIndex.get(fieldValue));
    }

    private String extractValue(Document doc) {
        JsonNode node = doc.get(fieldName);
        if (node == null || node.isNull()) return null;
        return node.asText();
    }
}
