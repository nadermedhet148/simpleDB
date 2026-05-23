package jsondb.storage.disk;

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
import jsondb.storage.index.IndexManager;
import jsondb.storage.wal.WalEntry;
import jsondb.storage.wal.WalManager;
import jsondb.storage.wal.WalRecovery;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

/**
 * File-system storage backend with Write-Ahead Log and RocksDB field indexes.
 *
 * Layout:
 *   <basePath>/<collection>/schema.json
 *   <basePath>/<collection>/documents/<id>.json
 *   <basePath>/<collection>/wal/wal.log
 *   <basePath>/<collection>/wal/checkpoint
 *   <basePath>/<collection>/index/   ← RocksDB instance (one CF per indexed field)
 *
 * Write path: WAL intent → document file → WAL commit → IndexManager update
 */
public class DiskStorageBackend implements StorageBackend {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private String       collectionName;
    private Path         collectionDir;
    private Path         documentsDir;
    private Path         schemaFile;
    private WalManager   wal;
    private IndexManager indexManager;

    @Override
    public void open(String collectionName, StorageConfig config) throws StorageException {
        try {
            this.collectionName = collectionName;
            collectionDir = Paths.get(config.getBasePath(), collectionName);
            documentsDir  = collectionDir.resolve("documents");
            schemaFile    = collectionDir.resolve("schema.json");
            Files.createDirectories(documentsDir);

            Path walDir         = collectionDir.resolve("wal");
            Path walFile        = walDir.resolve("wal.log");
            Path checkpointFile = walDir.resolve("checkpoint");
            Files.createDirectories(walDir);

            new WalRecovery().recover(walFile, checkpointFile, documentsDir);
            wal = new WalManager(walFile);
        } catch (IOException e) {
            throw new StorageException("Failed to open collection: " + collectionName, e);
        }
    }

    @Override
    public void close() throws StorageException {
        if (wal != null) {
            try { wal.close(); } catch (IOException e) {
                throw new StorageException("Failed to close WAL", e);
            }
        }
        if (indexManager != null) {
            writeCleanShutdownMarker();
            indexManager.close();
        }
    }

    @Override
    public void drop() throws StorageException {
        if (wal != null) {
            try { wal.close(); } catch (IOException ignored) {}
        }
        if (indexManager != null) {
            indexManager.close();
        }
        try {
            deleteRecursive(collectionDir);
        } catch (IOException e) {
            throw new StorageException("Failed to drop collection directory", e);
        }
    }

    // ---- CRUD ----

    @Override
    public void insert(Document document) throws StorageException, DuplicateKeyException {
        Path docFile = docPath(document.getId());
        if (Files.exists(docFile)) throw new DuplicateKeyException(document.getId());

        // O(1) unique constraint check via index
        if (indexManager != null) indexManager.checkUnique(document);

        try {
            long lsn = wal.append("insert", collectionName,
                                  document.getId(), document.toJson().toString());
            atomicWrite(docFile, document.toJson().toString());
            wal.commit(lsn);
        } catch (IOException e) {
            throw new StorageException("Insert failed: " + document.getId(), e);
        }
        if (indexManager != null) indexManager.onInsert(document);
    }

    @Override
    public Optional<Document> findById(String id) throws StorageException {
        Path docFile = docPath(id);
        if (!Files.exists(docFile)) return Optional.empty();
        return Optional.of(readDocument(docFile));
    }

    @Override
    public List<Document> findAll() throws StorageException {
        List<Document> docs = new ArrayList<>();
        try (Stream<Path> files = Files.list(documentsDir)) {
            for (Path file : (Iterable<Path>) files.filter(p -> p.toString().endsWith(".json"))::iterator) {
                docs.add(readDocument(file));
            }
        } catch (IOException e) {
            throw new StorageException("Failed to list documents directory", e);
        }
        return docs;
    }

    @Override
    public void update(Document document) throws StorageException {
        Path docFile = docPath(document.getId());
        if (!Files.exists(docFile)) {
            throw new StorageException("Document not found for update: " + document.getId());
        }
        Document oldDoc = (indexManager != null) ? readDocument(docFile) : null;

        try {
            long lsn = wal.append("update", collectionName,
                                  document.getId(), document.toJson().toString());
            atomicWrite(docFile, document.toJson().toString());
            wal.commit(lsn);
        } catch (IOException e) {
            throw new StorageException("Update failed: " + document.getId(), e);
        }
        if (indexManager != null) indexManager.onUpdate(oldDoc, document);
    }

    @Override
    public void delete(String id) throws StorageException {
        Document oldDoc = null;
        if (indexManager != null) {
            Path docFile = docPath(id);
            if (Files.exists(docFile)) oldDoc = readDocument(docFile);
        }
        try {
            long lsn = wal.append("delete", collectionName, id, null);
            Files.deleteIfExists(docPath(id));
            wal.commit(lsn);
        } catch (IOException e) {
            throw new StorageException("Delete failed: " + id, e);
        }
        if (indexManager != null && oldDoc != null) indexManager.onDelete(oldDoc);
    }

    // ---- Schema persistence ----

    @Override
    public void saveSchema(CollectionSchema schema) throws StorageException {
        atomicWrite(schemaFile, serializeSchema(schema));
        initIndexManager(schema);
    }

    @Override
    public Optional<CollectionSchema> loadSchema() throws StorageException {
        if (!Files.exists(schemaFile)) return Optional.empty();
        try {
            CollectionSchema schema = deserializeSchema(Files.readString(schemaFile));
            initIndexManager(schema);
            return Optional.of(schema);
        } catch (IOException e) {
            throw new StorageException("Failed to load schema", e);
        }
    }

    // ---- Index access ----

    @Override
    public IndexManager getIndexManager() { return indexManager; }

    // ---- WAL / replication feed ----

    @Override
    public long lastCommittedLsn() {
        return wal != null ? wal.lastCommittedLsn() : -1L;
    }

    @Override
    public List<WalEntry> committedEntriesSince(long fromLsn) {
        return wal != null ? wal.committedEntriesSince(fromLsn) : List.of();
    }

    @Override
    public void checkpoint() throws StorageException {
        if (wal == null) return;
        try {
            wal.checkpoint(wal.lastCommittedLsn());
        } catch (IOException e) {
            throw new StorageException("Failed to checkpoint WAL: " + e.getMessage());
        }
    }

    @Override
    public java.util.Map<String, Object> getMetrics() {
        if (wal == null) return java.util.Collections.emptyMap();
        java.util.Map<String, Object> m = new java.util.HashMap<>();
        m.put("lastCommittedLsn", wal.lastCommittedLsn());
        m.put("walSize", wal.getLogSize());
        if (indexManager != null) {
            m.put("indexes", indexManager.getMetrics());
        }
        return m;
    }

    // ---- Index manager init ----

    private void initIndexManager(CollectionSchema schema) throws StorageException {
        Path indexDir       = collectionDir.resolve("index");
        Path cleanShutdown  = indexDir.resolve(".clean_shutdown");

        indexManager = new IndexManager(indexDir, schema);

        boolean wasClean = Files.exists(cleanShutdown);
        try { Files.deleteIfExists(cleanShutdown); } catch (IOException ignored) {}

        boolean rebuildRequired = !wasClean || indexManager.needsRebuild();
        if (rebuildRequired) {
            List<Document> docs = findAll();
            if (!docs.isEmpty() || indexManager.needsRebuild()) {
                indexManager.rebuildAll(docs);
            }
        }
    }

    private void writeCleanShutdownMarker() {
        try {
            Path marker = collectionDir.resolve("index/.clean_shutdown");
            Files.createDirectories(marker.getParent());
            Files.writeString(marker, "");
        } catch (IOException ignored) {}
    }

    // ---- Schema serialisation ----

    private String serializeSchema(CollectionSchema schema) {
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
        return node.toPrettyString();
    }

    private CollectionSchema deserializeSchema(String json) throws IOException {
        JsonNode node  = MAPPER.readTree(json);
        String name    = node.get("collectionName").asText();
        boolean strict = node.get("strict").asBoolean(false);
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();
        node.get("fields").fields().forEachRemaining(entry -> {
            JsonNode fd    = entry.getValue();
            FieldType type = FieldType.valueOf(fd.get("type").asText().toUpperCase());
            boolean req    = fd.get("required").asBoolean(false);
            boolean uniq   = fd.get("unique").asBoolean(false);
            boolean idx    = fd.path("indexed").asBoolean(false);
            fields.put(entry.getKey(), new FieldDefinition(type, req, uniq, idx));
        });
        return new CollectionSchema(name, fields, strict);
    }

    // ---- Helpers ----

    private Document readDocument(Path file) throws StorageException {
        try {
            JsonNode node = MAPPER.readTree(Files.readString(file));
            return Document.fromJson(node);
        } catch (IOException e) {
            throw new StorageException("Failed to read document file: " + file, e);
        }
    }

    private void atomicWrite(Path target, String content) throws StorageException {
        Path tmp = target.getParent().resolve(target.getFileName() + ".tmp");
        try {
            Files.writeString(tmp, content,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.SYNC);
            Files.move(tmp, target,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new StorageException("Failed to write file: " + target, e);
        }
    }

    private Path docPath(String id) {
        String safeId = id.replaceAll("[^a-zA-Z0-9_\\-.]", "_");
        return documentsDir.resolve(safeId + ".json");
    }

    private void deleteRecursive(Path path) throws IOException {
        if (!Files.exists(path)) return;
        if (Files.isDirectory(path)) {
            try (Stream<Path> children = Files.list(path)) {
                for (Path child : (Iterable<Path>) children::iterator) {
                    deleteRecursive(child);
                }
            }
        }
        Files.deleteIfExists(path);
    }
}
