package jsondb.storage.index;

import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.core.model.FieldDefinition;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageException;
import org.rocksdb.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Owns one RocksDB instance per collection and one {@link RocksDbFieldIndex} per indexed field.
 *
 * Schema fingerprint is stored in a {@code __meta} column family.  If the fingerprint does not
 * match the current schema on open, {@link #needsRebuild()} returns {@code true} and the caller
 * must invoke {@link #rebuildAll(List)} before accepting requests.
 */
public class IndexManager implements AutoCloseable {

    private static final Logger LOG     = Logger.getLogger(IndexManager.class.getName());
    private static final String META_CF = "__meta";
    private static final String FP_KEY  = "schema_fingerprint";

    static { RocksDB.loadLibrary(); }

    private final CollectionSchema               schema;
    private final Map<String, RocksDbFieldIndex> indexes    = new LinkedHashMap<>();
    private final List<ColumnFamilyHandle>       allHandles = new ArrayList<>();
    private       ColumnFamilyHandle             metaHandle;
    private       RocksDB                        db;
    private final boolean                        needsRebuild;

    public IndexManager(Path indexDir, CollectionSchema schema) throws StorageException {
        this.schema = schema;

        List<String> indexedFields = schema.getFields().entrySet().stream()
                .filter(e -> e.getValue().isIndexed())
                .map(Map.Entry::getKey)
                .toList();

        try {
            java.nio.file.Files.createDirectories(indexDir);

            // Determine column families that already exist on disk
            Set<String> existing = listExistingCFs(indexDir.toString());

            // Build the full set of CF names we need
            LinkedHashSet<String> needed = new LinkedHashSet<>();
            needed.add("default");
            needed.add(META_CF);
            needed.addAll(indexedFields);
            needed.addAll(existing);   // keep any obsolete CFs so RocksDB can open cleanly

            List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
            for (String cf : needed) {
                byte[] name = cf.equals("default")
                        ? RocksDB.DEFAULT_COLUMN_FAMILY
                        : cf.getBytes(StandardCharsets.UTF_8);
                descriptors.add(new ColumnFamilyDescriptor(name, new ColumnFamilyOptions()));
            }

            DBOptions dbOptions = new DBOptions()
                    .setCreateIfMissing(true)
                    .setCreateMissingColumnFamilies(true);

            db = RocksDB.open(dbOptions, indexDir.toString(), descriptors, allHandles);

            // Map CF names → handles
            List<String> neededList = new ArrayList<>(needed);
            Map<String, ColumnFamilyHandle> handleMap = new HashMap<>();
            for (int i = 0; i < neededList.size(); i++) {
                handleMap.put(neededList.get(i), allHandles.get(i));
            }
            metaHandle = handleMap.get(META_CF);

            // Create FieldIndex per indexed field
            for (String fieldName : indexedFields) {
                FieldDefinition fd = schema.getFields().get(fieldName);
                ColumnFamilyHandle cfh = handleMap.get(fieldName);
                if (cfh != null) {
                    indexes.put(fieldName, new RocksDbFieldIndex(
                            db, cfh, fieldName, fd.getType(), fd.isUnique()));
                }
            }

            this.needsRebuild = checkNeedsRebuild(indexedFields);

        } catch (Exception e) {
            throw new StorageException("Failed to open RocksDB index for collection "
                    + schema.getCollectionName(), e);
        }
    }

    // ---- Public API ----

    public boolean needsRebuild() { return needsRebuild; }

    public CollectionSchema getSchema() { return schema; }
    
    public Map<String, Object> getMetrics() {
        Map<String, Object> m = new HashMap<>();
        m.put("collection", schema.getCollectionName());
        m.put("indexCount", indexes.size());
        m.put("indexedFields", new ArrayList<>(indexes.keySet()));
        
        Map<String, Object> detail = new HashMap<>();
        for (Map.Entry<String, RocksDbFieldIndex> e : indexes.entrySet()) {
            Map<String, Object> idxM = new HashMap<>();
            idxM.put("fieldName", e.getKey());
            // RocksDB CF metrics could be added here if needed
            detail.put(e.getKey(), idxM);
        }
        m.put("details", detail);
        
        return m;
    }

    /** Returns the {@link FieldIndex} for {@code fieldName}, or empty if not indexed. */
    public Optional<FieldIndex> indexFor(String fieldName) {
        return Optional.ofNullable(indexes.get(fieldName));
    }

    public void onInsert(Document doc) throws StorageException, DuplicateKeyException {
        for (RocksDbFieldIndex idx : indexes.values()) idx.onInsert(doc);
    }

    public void onUpdate(Document oldDoc, Document newDoc) throws StorageException, DuplicateKeyException {
        for (RocksDbFieldIndex idx : indexes.values()) idx.onUpdate(oldDoc, newDoc);
    }

    public void onDelete(Document doc) throws StorageException {
        for (RocksDbFieldIndex idx : indexes.values()) idx.onDelete(doc);
    }

    /**
     * Verifies unique constraints for all unique+indexed fields before an insert.
     * Throws {@link DuplicateKeyException} on the first violation.
     */
    public void checkUnique(Document doc) throws StorageException, DuplicateKeyException {
        for (Map.Entry<String, RocksDbFieldIndex> e : indexes.entrySet()) {
            FieldDefinition fd = schema.getFields().get(e.getKey());
            if (fd == null || !fd.isUnique()) continue;

            com.fasterxml.jackson.databind.JsonNode node = doc.get(e.getKey());
            if (node == null || node.isNull()) continue;

            Object value = TypedKeyEncoder.jsonToObject(fd.getType(), node);
            List<String> ids = e.getValue().lookup(value);
            if (!ids.isEmpty()) {
                throw new DuplicateKeyException(
                        "Unique constraint violated on field '" + e.getKey() + "'");
            }
        }
    }

    /** Clears all indexes and rebuilds them from {@code allDocuments}. */
    public void rebuildAll(List<Document> allDocuments) throws StorageException {
        LOG.info("Rebuilding indexes for collection " + schema.getCollectionName()
                + " (" + allDocuments.size() + " documents)");
        for (RocksDbFieldIndex idx : indexes.values()) {
            idx.rebuild(allDocuments);
        }
        persistFingerprint();
        LOG.info("Index rebuild complete for " + schema.getCollectionName());
    }

    @Override
    public void close() {
        indexes.values().forEach(FieldIndex::close);
        allHandles.forEach(ColumnFamilyHandle::close);
        if (db != null) db.close();
    }

    // ---- Fingerprint helpers ----

    private boolean checkNeedsRebuild(List<String> indexedFields) {
        String current = computeFingerprint(indexedFields);
        try {
            byte[] stored = db.get(metaHandle,
                    FP_KEY.getBytes(StandardCharsets.UTF_8));
            if (stored == null) return true;
            return !current.equals(new String(stored, StandardCharsets.UTF_8));
        } catch (RocksDBException e) {
            return true;
        }
    }

    private void persistFingerprint() throws StorageException {
        List<String> indexedFields = new ArrayList<>(indexes.keySet());
        String fp = computeFingerprint(indexedFields);
        try {
            db.put(metaHandle,
                    FP_KEY.getBytes(StandardCharsets.UTF_8),
                    fp.getBytes(StandardCharsets.UTF_8));
        } catch (RocksDBException e) {
            throw new StorageException("Failed to persist index fingerprint", e);
        }
    }

    private String computeFingerprint(List<String> indexedFields) {
        return indexedFields.stream().sorted().map(f -> {
            FieldDefinition fd = schema.getFields().get(f);
            return f + ":" + fd.getType().name() + ":" + fd.isUnique();
        }).collect(Collectors.joining(","));
    }

    // ---- Static helpers ----

    private static Set<String> listExistingCFs(String dbPath) {
        try {
            return RocksDB.listColumnFamilies(new Options(), dbPath)
                    .stream()
                    .map(b -> new String(b, StandardCharsets.UTF_8))
                    .collect(Collectors.toSet());
        } catch (RocksDBException e) {
            return Set.of("default");
        }
    }
}
