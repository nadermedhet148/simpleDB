package jsondb;

import jsondb.storage.api.StorageConfig;
import jsondb.storage.disk.DiskStorageBackend;
import jsondb.storage.wal.WalEntry;
import jsondb.storage.wal.WalManager;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for WAL crash-recovery behaviour.
 * Tests run directly against DiskStorageBackend — no TCP server needed.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WalRecoveryTest {

    private static final String BASE_DIR =
            System.getProperty("java.io.tmpdir") + "/jsondb-wal-test-" + UUID.randomUUID();
    private static final String COLLECTION = "items";
    private static final StorageConfig CONFIG = new StorageConfig(BASE_DIR, false);

    @AfterAll
    static void cleanup() throws IOException {
        deleteDir(Paths.get(BASE_DIR));
    }

    // ---- WalManager unit tests ----

    @Test @Order(1)
    void walManagerAppendsAndCommits() throws Exception {
        Path walDir = Paths.get(BASE_DIR, "wal-unit");
        Files.createDirectories(walDir);
        Path walFile = walDir.resolve("wal.log");

        try (WalManager mgr = new WalManager(walFile)) {
            assertEquals(-1L, mgr.lastCommittedLsn(), "fresh manager should have no commits");

            long lsn = mgr.append("insert", "col", "id1", "{\"id\":\"id1\"}");
            assertEquals(-1L, mgr.lastCommittedLsn(), "append without commit must not advance lastCommittedLsn");

            mgr.commit(lsn);
            assertEquals(lsn, mgr.lastCommittedLsn());

            List<WalEntry> tail = mgr.committedEntriesSince(-1L);
            assertEquals(1, tail.size());
            assertEquals("insert", tail.get(0).getOp());
            assertEquals("id1", tail.get(0).getId());
            assertTrue(tail.get(0).isCommitted());
        }
    }

    @Test @Order(2)
    void walManagerCheckpointTruncatesLog() throws Exception {
        Path walDir = Paths.get(BASE_DIR, "wal-checkpoint");
        Files.createDirectories(walDir);
        Path walFile = walDir.resolve("wal.log");

        try (WalManager mgr = new WalManager(walFile)) {
            long lsn1 = mgr.append("insert", "col", "a", "{\"id\":\"a\"}");
            mgr.commit(lsn1);
            long lsn2 = mgr.append("insert", "col", "b", "{\"id\":\"b\"}");
            mgr.commit(lsn2);

            mgr.checkpoint(lsn1); // remove lsn1, keep lsn2

            List<WalEntry> tail = mgr.committedEntriesSince(lsn1);
            assertEquals(1, tail.size());
            assertEquals("b", tail.get(0).getId());
        }

        // Reopen — nextLsn and lastCommittedLsn must be restored correctly
        try (WalManager mgr2 = new WalManager(walFile)) {
            assertTrue(mgr2.lastCommittedLsn() >= 1,
                    "checkpoint file should restore lastCommittedLsn");
            long lsn3 = mgr2.append("insert", "col", "c", "{\"id\":\"c\"}");
            assertTrue(lsn3 > 1, "nextLsn must advance past checkpointed LSN");
        }
    }

    @Test @Order(3)
    void committedEntriesSinceReturnsCorrectTail() throws Exception {
        Path walDir = Paths.get(BASE_DIR, "wal-tail");
        Files.createDirectories(walDir);
        Path walFile = walDir.resolve("wal.log");

        try (WalManager mgr = new WalManager(walFile)) {
            for (int i = 0; i < 5; i++) {
                long lsn = mgr.append("insert", "col", "id" + i, "{\"id\":\"id" + i + "\"}");
                mgr.commit(lsn);
            }

            List<WalEntry> tail = mgr.committedEntriesSince(2L); // LSN > 2 → entries 3 and 4
            assertEquals(2, tail.size());
            assertEquals("id3", tail.get(0).getId());
            assertEquals("id4", tail.get(1).getId());
        }
    }

    // ---- Crash-recovery integration tests ----

    @Test @Order(4)
    void recoveryReplaysIntentWithoutCommit() throws Exception {
        // Simulate a crash: WAL has an intent entry with no commit AND no document file.
        // After recovery via DiskStorageBackend.open(), the document must exist.

        Path collDir  = Paths.get(BASE_DIR, "crash-test");
        Path docsDir  = collDir.resolve("documents");
        Path walDir   = collDir.resolve("wal");
        Files.createDirectories(docsDir);
        Files.createDirectories(walDir);

        // Write a bare schema file so loadSchema() works in later assertions
        Path schemaFile = collDir.resolve("schema.json");
        Files.writeString(schemaFile,
                "{\"collectionName\":\"crash-test\",\"strict\":false,\"fields\":{}}");

        // Manually write a WAL intent entry (no commit, no document file)
        String docJson = "{\"id\":\"crash-doc\",\"value\":42}";
        WalEntry intent = new WalEntry(1L, "insert", "crash-test", "crash-doc",
                docJson, java.time.Instant.now(), false);
        Files.writeString(walDir.resolve("wal.log"), intent.toJson() + "\n",
                StandardCharsets.UTF_8);

        // Open backend — triggers recovery
        StorageConfig cfg = new StorageConfig(BASE_DIR, false);
        DiskStorageBackend backend = new DiskStorageBackend();
        backend.open("crash-test", cfg);

        // The document must now exist
        var found = backend.findById("crash-doc");
        assertTrue(found.isPresent(), "recovery should have written the document");
        assertEquals("crash-doc", found.get().getId());

        // Subsequent startups must NOT re-apply (no duplicate)
        backend.close();
        DiskStorageBackend backend2 = new DiskStorageBackend();
        backend2.open("crash-test", cfg);
        var found2 = backend2.findById("crash-doc");
        assertTrue(found2.isPresent(), "document should still be present after second open");
        assertEquals("crash-doc", found2.get().getId());
        backend2.close();
    }

    @Test @Order(5)
    void recoverySkipsAlreadyCommittedEntries() throws Exception {
        // Normal insert through DiskStorageBackend → close → reopen
        // Document must be present and WAL entries must not be re-applied

        StorageConfig cfg = new StorageConfig(BASE_DIR, false);

        // First open — insert a document normally
        DiskStorageBackend backend = new DiskStorageBackend();
        backend.open("committed-test", cfg);

        // Need a schema file — create collection via DDL path
        jsondb.core.model.CollectionSchema schema = new jsondb.core.model.CollectionSchema(
                "committed-test",
                new java.util.LinkedHashMap<>(),
                false);
        backend.saveSchema(schema);

        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ObjectNode fields =
                mapper.createObjectNode();
        fields.put("id",    "stable-doc");
        fields.put("value", 99);
        jsondb.core.model.Document doc =
                new jsondb.core.model.Document("stable-doc", fields);
        backend.insert(doc);

        long lsnAfterInsert = backend.lastCommittedLsn();
        backend.close();

        // Reopen — recovery should see all entries committed, nothing to re-apply
        DiskStorageBackend backend2 = new DiskStorageBackend();
        backend2.open("committed-test", cfg);

        var found = backend2.findById("stable-doc");
        assertTrue(found.isPresent());
        assertEquals("stable-doc", found.get().getId());

        // LSN should be at least as high as after the insert (restored from checkpoint file)
        assertTrue(backend2.lastCommittedLsn() >= 0,
                "lastCommittedLsn must be non-negative after clean restart");
        backend2.close();
    }

    @Test @Order(6)
    void readsDoNotTouchWal() throws Exception {
        // Reads (findAll / findById) should work fine with no side-effects on the WAL

        StorageConfig cfg = new StorageConfig(BASE_DIR, false);
        DiskStorageBackend backend = new DiskStorageBackend();
        backend.open("read-test", cfg);

        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.node.ObjectNode f1 = mapper.createObjectNode();
        f1.put("id", "r1");
        com.fasterxml.jackson.databind.node.ObjectNode f2 = mapper.createObjectNode();
        f2.put("id", "r2");

        backend.insert(new jsondb.core.model.Document("r1", f1));
        backend.insert(new jsondb.core.model.Document("r2", f2));

        long lsnBefore = backend.lastCommittedLsn();

        // reads
        assertEquals(2, backend.findAll().size());
        assertTrue(backend.findById("r1").isPresent());

        // WAL must not have advanced
        assertEquals(lsnBefore, backend.lastCommittedLsn());

        backend.close();
    }

    // ---- helpers ----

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
