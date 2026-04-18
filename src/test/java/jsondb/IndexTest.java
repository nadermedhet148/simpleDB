package jsondb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.*;
import jsondb.core.query.*;
import jsondb.core.query.filter.EqFilter;
import jsondb.storage.api.*;
import jsondb.storage.disk.DiskStorageBackend;
import jsondb.storage.index.IndexManager;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit/integration tests for Phase 2.6 — RocksDB field indexes.
 * Runs directly against DiskStorageBackend — no TCP server needed.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IndexTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String BASE_DIR =
            System.getProperty("java.io.tmpdir") + "/jsondb-index-test-" + UUID.randomUUID();
    private static final StorageConfig CONFIG = new StorageConfig(BASE_DIR, false);

    @AfterAll
    static void cleanup() throws IOException {
        deleteDir(Paths.get(BASE_DIR));
    }

    // ---- helpers ----

    private static CollectionSchema schemaWith(String collection, boolean strict,
                                                String... indexedFields) {
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();
        for (String f : indexedFields) {
            fields.put(f, new FieldDefinition(FieldType.STRING, false, false, true));
        }
        return new CollectionSchema(collection, fields, strict);
    }

    private static CollectionSchema schemaWithUnique(String collection, String... uniqueFields) {
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();
        for (String f : uniqueFields) {
            fields.put(f, new FieldDefinition(FieldType.STRING, false, true, false));
        }
        return new CollectionSchema(collection, fields, false);
    }

    private static Document doc(String id, String... kvPairs) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("id", id);
        for (int i = 0; i + 1 < kvPairs.length; i += 2) {
            node.put(kvPairs[i], kvPairs[i + 1]);
        }
        return new Document(id, node);
    }

    private static DiskStorageBackend openBackend(String collection, CollectionSchema schema)
            throws StorageException {
        DiskStorageBackend backend = new DiskStorageBackend();
        backend.open(collection, CONFIG);
        backend.saveSchema(schema);
        return backend;
    }

    // ---- Tests ----

    @Test @Order(1)
    void indexManagerIsInitialisedForIndexedField() throws Exception {
        CollectionSchema schema = schemaWith("idx-init", false, "email");
        DiskStorageBackend backend = openBackend("idx-init", schema);
        try {
            IndexManager im = backend.getIndexManager();
            assertNotNull(im, "IndexManager must be present when schema has indexed fields");
            assertTrue(im.indexFor("email").isPresent(), "index for 'email' must exist");
        } finally {
            backend.close();
        }
    }

    @Test @Order(2)
    void pointLookupViaIndex() throws Exception {
        CollectionSchema schema = schemaWith("idx-point", false, "email");
        DiskStorageBackend backend = openBackend("idx-point", schema);
        try {
            backend.insert(doc("u1", "email", "alice@example.com"));
            backend.insert(doc("u2", "email", "bob@example.com"));
            backend.insert(doc("u3", "email", "alice@example.com")); // same email

            IndexManager im = backend.getIndexManager();
            List<String> hits = im.indexFor("email").get()
                    .lookup("alice@example.com");
            assertEquals(2, hits.size(), "two docs share the same email");
            assertTrue(hits.containsAll(List.of("u1", "u3")));
        } finally {
            backend.close();
        }
    }

    @Test @Order(3)
    void indexRemovedOnDelete() throws Exception {
        CollectionSchema schema = schemaWith("idx-delete", false, "tag");
        DiskStorageBackend backend = openBackend("idx-delete", schema);
        try {
            backend.insert(doc("d1", "tag", "red"));
            backend.insert(doc("d2", "tag", "red"));

            backend.delete("d1");

            List<String> hits = backend.getIndexManager().indexFor("tag").get().lookup("red");
            assertEquals(1, hits.size());
            assertEquals("d2", hits.get(0));
        } finally {
            backend.close();
        }
    }

    @Test @Order(4)
    void indexUpdatedOnUpdate() throws Exception {
        CollectionSchema schema = schemaWith("idx-update", false, "status");
        DiskStorageBackend backend = openBackend("idx-update", schema);
        try {
            backend.insert(doc("x1", "status", "active"));

            // Change status from "active" to "inactive"
            backend.update(doc("x1", "status", "inactive"));

            List<String> active   = backend.getIndexManager().indexFor("status").get().lookup("active");
            List<String> inactive = backend.getIndexManager().indexFor("status").get().lookup("inactive");

            assertTrue(active.isEmpty(),   "old index entry must be removed");
            assertEquals(List.of("x1"), inactive, "new index entry must be present");
        } finally {
            backend.close();
        }
    }

    @Test @Order(5)
    void uniqueConstraintEnforcedViaIndex() throws Exception {
        CollectionSchema schema = schemaWithUnique("idx-unique", "username");
        DiskStorageBackend backend = openBackend("idx-unique", schema);
        try {
            backend.insert(doc("p1", "username", "alice"));
            assertThrows(DuplicateKeyException.class,
                    () -> backend.insert(doc("p2", "username", "alice")),
                    "second insert with same unique field value must throw DuplicateKeyException");
        } finally {
            backend.close();
        }
    }

    @Test @Order(6)
    void queryExecutorUsesIndexFastPath() throws Exception {
        CollectionSchema schema = schemaWith("idx-query", false, "city");
        DiskStorageBackend backend = openBackend("idx-query", schema);
        try {
            backend.insert(doc("q1", "city", "Paris"));
            backend.insert(doc("q2", "city", "London"));
            backend.insert(doc("q3", "city", "Paris"));

            // Build a query plan that filters on "city" = "Paris"
            ObjectNode filterNode = MAPPER.createObjectNode();
            filterNode.put("city", "Paris");
            ObjectNode queryBody = MAPPER.createObjectNode();
            queryBody.set("filter", filterNode);

            QueryPlan plan = new QueryParser().parse(queryBody);
            QueryExecutor executor = new QueryExecutor();
            List<Document> results = executor.execute(plan, backend, backend.getIndexManager());

            assertEquals(2, results.size(), "index-based query must return 2 Paris docs");
            List<String> ids = results.stream().map(Document::getId).toList();
            assertTrue(ids.containsAll(List.of("q1", "q3")));
        } finally {
            backend.close();
        }
    }

    @Test @Order(7)
    void indexRebuiltAfterCrash() throws Exception {
        String collection = "idx-crash";
        CollectionSchema schema = schemaWith(collection, false, "kind");
        DiskStorageBackend backend = openBackend(collection, schema);
        backend.insert(doc("c1", "kind", "A"));
        backend.insert(doc("c2", "kind", "B"));
        backend.close();

        // Simulate crash: remove the clean-shutdown marker
        Path marker = Paths.get(BASE_DIR, collection, "index/.clean_shutdown");
        Files.deleteIfExists(marker);

        // Reopen — should trigger index rebuild
        DiskStorageBackend backend2 = new DiskStorageBackend();
        backend2.open(collection, CONFIG);
        backend2.loadSchema(); // triggers initIndexManager

        IndexManager im = backend2.getIndexManager();
        assertNotNull(im);
        List<String> hits = im.indexFor("kind").get().lookup("A");
        assertEquals(List.of("c1"), hits, "index must be correctly rebuilt after crash recovery");
        backend2.close();
    }

    @Test @Order(8)
    void dropCollectionClearsIndexDirectory() throws Exception {
        String collection = "idx-drop";
        CollectionSchema schema = schemaWith(collection, false, "color");
        DiskStorageBackend backend = openBackend(collection, schema);
        backend.insert(doc("e1", "color", "blue"));
        backend.drop();

        Path collDir = Paths.get(BASE_DIR, collection);
        assertFalse(Files.exists(collDir), "drop must remove the entire collection directory");
    }

    @Test @Order(9)
    void indexNotPresentForNonIndexedField() throws Exception {
        // Schema with a plain (non-indexed, non-unique) field
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();
        fields.put("name", new FieldDefinition(FieldType.STRING, false, false, false));
        CollectionSchema schema = new CollectionSchema("idx-plain", fields, false);

        DiskStorageBackend backend = new DiskStorageBackend();
        backend.open("idx-plain", CONFIG);
        backend.saveSchema(schema);
        try {
            IndexManager im = backend.getIndexManager();
            // IndexManager may be null (no indexed fields) or present but without the field
            if (im != null) {
                assertTrue(im.indexFor("name").isEmpty(),
                        "non-indexed field must not have an index entry");
            }
        } finally {
            backend.close();
        }
    }

    // ---- helper ----

    private static void deleteDir(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        Files.walkFileTree(dir, new SimpleFileVisitor<>() {
            public FileVisitResult visitFile(Path f, BasicFileAttributes a) throws IOException {
                Files.delete(f); return FileVisitResult.CONTINUE;
            }
            public FileVisitResult postVisitDirectory(Path d, IOException e) throws IOException {
                Files.delete(d); return FileVisitResult.CONTINUE;
            }
        });
    }
}
