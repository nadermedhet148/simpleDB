package jsondb.core.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.core.query.QueryExecutor;
import jsondb.core.query.QueryParser;
import jsondb.core.query.QueryPlan;
import jsondb.core.query.update.PatchApplicator;
import jsondb.core.schema.SchemaValidator;
import jsondb.core.schema.ValidationResult;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageBackend;
import jsondb.storage.api.StorageException;
import jsondb.storage.index.IndexManager;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Ties together schema validation, query parsing/execution, and storage for a single collection.
 */
public class CollectionEngine {

    private final StorageBackend  storage;
    private final CollectionSchema schema;
    private final IndexManager     indexes;   // persistent field indexes (RocksDB)
    private final Map<String, CollectionIndex> inMemoryIndexes = new ConcurrentHashMap<>();
    private final SchemaValidator  validator  = new SchemaValidator();
    private final QueryParser      parser     = new QueryParser();
    private final QueryExecutor    executor   = new QueryExecutor();
    private final PatchApplicator  patcher    = new PatchApplicator();

    public CollectionEngine(StorageBackend storage, CollectionSchema schema) throws StorageException {
        this.storage = storage;
        this.schema  = schema;
        this.indexes = storage.getIndexManager();

        // Build in-memory indexes for fields marked as unique
        schema.getFields().forEach((name, def) -> {
            if (def.isUnique()) {
                inMemoryIndexes.put(name, new CollectionIndex(name));
            }
        });

        if (!inMemoryIndexes.isEmpty()) {
            for (CollectionIndex index : inMemoryIndexes.values()) {
                index.build(storage);
            }
        }
    }

    public CollectionSchema getSchema() { return schema; }

    // ---- DML ----

    public InsertResult insert(JsonNode documentNode) throws StorageException, DuplicateKeyException {
        Document doc = buildDocument(documentNode);

        ValidationResult validation = validator.validate(doc, schema);
        if (!validation.isValid()) {
            throw new StorageException("Schema validation failed: " + validation.getErrors());
        }

        storage.insert(doc);
        inMemoryIndexes.values().forEach(idx -> idx.onInsert(doc));
        return new InsertResult(doc.getId());
    }

    public List<Document> find(JsonNode body) throws StorageException {
        QueryPlan plan = parser.parse(body);
        return executor.execute(plan, storage, indexes, new ArrayList<>(inMemoryIndexes.values()));
    }

    public UpdateResult update(JsonNode body) throws StorageException {
        JsonNode   filterNode = body.path("filter");
        JsonNode   patchNode  = body.path("patch");
        boolean    multi      = body.path("multi").asBoolean(false);

        QueryPlan plan = parser.parse(body);  // uses "filter" sub-node
        List<Document> matched = executor.execute(plan, storage, indexes, new ArrayList<>(inMemoryIndexes.values()));

        if (matched.isEmpty()) return new UpdateResult(0, 0);

        List<Document> toUpdate = multi ? matched : List.of(matched.get(0));
        int modified = 0;

        for (Document doc : toUpdate) {
            Document patched = patcher.apply(doc, patchNode);

            ValidationResult validation = validator.validate(patched, schema);
            if (!validation.isValid()) {
                throw new StorageException("Schema validation failed after patch: " + validation.getErrors());
            }

            storage.update(patched);
            inMemoryIndexes.values().forEach(idx -> idx.onUpdate(doc, patched));
            modified++;
        }

        return new UpdateResult(matched.size(), modified);
    }

    public DeleteResult delete(JsonNode body) throws StorageException {
        boolean multi = body.path("multi").asBoolean(false);

        QueryPlan plan = parser.parse(body);
        List<Document> matched = executor.execute(plan, storage, indexes, new ArrayList<>(inMemoryIndexes.values()));

        if (matched.isEmpty()) return new DeleteResult(0);

        List<Document> toDelete = multi ? matched : List.of(matched.get(0));
        for (Document doc : toDelete) {
            storage.delete(doc.getId());
            inMemoryIndexes.values().forEach(idx -> idx.onDelete(doc));
        }

        return new DeleteResult(toDelete.size());
    }

    // ---- Helpers ----

    private Document buildDocument(JsonNode node) throws StorageException {
        if (!node.isObject()) throw new StorageException("Document must be a JSON object");
        if (!node.has("id") || node.get("id").isNull()) {
            throw new StorageException("Document must have a non-null 'id' field");
        }

        ObjectNode fields = (ObjectNode) node.deepCopy();
        // Set server-managed metadata on first insert if not present
        if (!fields.has("_version")) {
            fields.put("_version", 1);
        }
        if (!fields.has("_updatedAt")) {
            fields.put("_updatedAt", Instant.now().toString());
        }

        return new Document(fields.get("id").asText(), fields);
    }
}
