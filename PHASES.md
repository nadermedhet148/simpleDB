# JsonDB — Implementation Phases

A document-oriented JSON database built in Java with a TCP interface, pluggable storage backends,
and a masterless distributed architecture.

---

## Table of Contents

1. [Phase 1 — Single-Node Foundation](#phase-1--single-node-foundation)
2. [Phase 2 — SQLite Backend](#phase-2--sqlite-backend)
3. [Phase 2.5 — Write-Ahead Log (Disk Backend)](#phase-25--write-ahead-log-disk-backend)
4. [Phase 2.6 — LSM Tree Field Indexes](#phase-26--lsm-tree-field-indexes)
5. [Phase 2.7 — Embedded Web UI](#phase-27--embedded-web-ui)
6. [Phase 3 — Distributed Membership & Partitioning](#phase-3--distributed-membership--partitioning)
7. [Phase 4 — Replication & Fault Tolerance](#phase-4--replication--fault-tolerance)
8. [Phase 5 — Hardening & Production Readiness](#phase-5--hardening--production-readiness)
9. [Architecture Overview](#architecture-overview)
10. [Wire Protocol](#wire-protocol)
11. [Query Language Reference](#query-language-reference)
12. [Configuration Reference](#configuration-reference)

---

## Phase 1 — Single-Node Foundation

**Goal:** A fully working single-node JSON database reachable over TCP. Supports DDL (create/drop
collections with schema) and DML (insert, find, update, delete) using a JSON query language.
All data persisted to disk as JSON files.

### Deliverables

- Core data model (`Document`, `CollectionSchema`, `FieldDefinition`)
- Disk-based storage backend
- Schema registry and validator
- JSON query parser and executor (in-memory filter evaluation)
- TCP server with length-prefixed wire framing
- DDL and DML request handlers

### Package Layout

```
jsondb/
├── core/
│   ├── model/
│   │   ├── Document.java
│   │   ├── CollectionSchema.java
│   │   └── FieldDefinition.java
│   ├── query/
│   │   ├── QueryParser.java
│   │   ├── QueryPlan.java
│   │   ├── QueryExecutor.java
│   │   ├── FilterExpression.java       (interface)
│   │   ├── filter/
│   │   │   ├── EqFilter.java
│   │   │   ├── ComparisonFilter.java   ($gt, $gte, $lt, $lte, $ne)
│   │   │   ├── InFilter.java           ($in, $nin)
│   │   │   ├── ContainsFilter.java     ($contains — array membership)
│   │   │   ├── ExistsFilter.java       ($exists)
│   │   │   ├── RegexFilter.java        ($regex)
│   │   │   ├── AndFilter.java
│   │   │   ├── OrFilter.java
│   │   │   └── NotFilter.java
│   │   └── update/
│   │       ├── UpdatePatch.java
│   │       └── PatchApplicator.java    ($set, $unset, $inc, $push, $pull)
│   ├── schema/
│   │   ├── SchemaRegistry.java
│   │   └── SchemaValidator.java
│   └── engine/
│       ├── CollectionEngine.java
│       ├── InsertResult.java
│       ├── UpdateResult.java
│       └── DeleteResult.java
├── storage/
│   ├── api/
│   │   ├── StorageBackend.java         (interface)
│   │   ├── StorageConfig.java
│   │   ├── StorageFactory.java         (interface)
│   │   └── StorageException.java
│   └── disk/
│       ├── DiskStorageBackend.java
│       └── DiskStorageFactory.java
├── protocol/
│   ├── wire/
│   │   ├── WireCodec.java              (read/write frames)
│   │   └── WireFrame.java
│   └── codec/
│       ├── RequestDecoder.java
│       ├── ResponseEncoder.java
│       ├── Request.java
│       └── Response.java
└── server/
    ├── TcpServer.java
    ├── ConnectionHandler.java
    ├── RequestRouter.java
    ├── DDLHandler.java
    └── DMLHandler.java
```

### Core Interfaces & Classes

#### Document

```java
// Thin wrapper around a Jackson ObjectNode.
// The "id" field is always a top-level string — required for all documents.
public record Document(String id, ObjectNode fields) {
    public static Document fromJson(JsonNode node);
    public JsonNode toJson();
    // Supports dot-notation field paths: "address.city"
    public Object get(String fieldPath);
    // Server-managed metadata fields
    public long version();          // _version: monotonic integer
    public Instant updatedAt();     // _updatedAt: server timestamp
}
```

#### CollectionSchema

```java
public record CollectionSchema(
    String collectionName,
    Map<String, FieldDefinition> fields,
    boolean strict   // true: reject extra fields; false: allow extra fields
) {}

public record FieldDefinition(
    FieldType type,       // STRING, INTEGER, FLOAT, BOOLEAN, ARRAY, OBJECT
    boolean required,
    boolean unique
) {}
```

#### StorageBackend

```java
public interface StorageBackend extends AutoCloseable {
    // Lifecycle
    void open(String collectionName, StorageConfig config) throws StorageException;
    void close() throws StorageException;
    void drop() throws StorageException;

    // CRUD — storage is intentionally dumb; filtering happens above this layer
    void insert(Document document) throws StorageException, DuplicateKeyException;
    Optional<Document> findById(String id) throws StorageException;
    List<Document> findAll() throws StorageException;   // full scan
    void update(Document document) throws StorageException;
    void delete(String id) throws StorageException;

    // Schema persistence
    void saveSchema(CollectionSchema schema) throws StorageException;
    Optional<CollectionSchema> loadSchema() throws StorageException;

    // Optional batch import
    default void insertBatch(List<Document> docs) throws StorageException {
        for (Document d : docs) insert(d);
    }
}
```

#### Disk Storage Layout

```
data/
  users/
    schema.json          ← CollectionSchema serialized as JSON
    documents/
      <id>.json          ← one file per document, filename = document id
      <id>.json
  orders/
    schema.json
    documents/
      ...
```

- **Writes:** write to `<id>.json.tmp` then atomically rename to `<id>.json` (`Files.move` with `ATOMIC_MOVE`)
- **Reads:** `Files.readString` by id, or stream all `.json` files in `documents/` for full scan
- **Deletes:** `Files.delete`
- **Schema:** read/write `schema.json` in the collection root directory

#### QueryExecutor

```java
public class QueryExecutor {
    public List<Document> execute(QueryPlan plan, StorageBackend storage) {
        return storage.findAll().stream()
            .filter(doc -> plan.filter().matches(doc))
            .sorted(plan.sort().comparator())
            .skip(plan.offset())
            .limit(plan.limit() > 0 ? plan.limit() : Long.MAX_VALUE)
            .map(doc -> plan.projection().apply(doc))
            .collect(toList());
    }
}
```

#### TCP Server

- One thread per connection using a cached/fixed `ExecutorService`
- Each connection runs a `ConnectionHandler` loop:
  1. Read frame from `InputStream` (magic check → read 4-byte length → read payload)
  2. Decode JSON payload into `Request`
  3. Dispatch to `RequestRouter`
  4. Encode `Response` → write frame to `OutputStream`
- Clean shutdown via `ServerSocket.close()` — active handlers drain naturally

### Milestone Checklist

- [ ] `createCollection` with schema definition
- [ ] `dropCollection`
- [ ] `insert` with schema validation
- [ ] `find` with all filter operators
- [ ] `find` with projection, sort, limit, offset
- [ ] `update` with `$set`, `$unset`, `$inc`, `$push`, `$pull`
- [ ] `delete` single and multi
- [ ] Atomic file writes (no torn documents on crash)
- [ ] TCP server accepts concurrent connections
- [ ] End-to-end integration test via raw TCP socket

---

## Phase 2 — SQLite Backend

**Goal:** Add SQLite as an alternative storage backend. The engine and query layer are untouched —
only `StorageFactory` and a new `SQLiteStorageBackend` are added. Backend is selected via config.

### Deliverables

- `SQLiteStorageBackend` implementing `StorageBackend`
- Updated `StorageFactory` to select `disk` or `sqlite` from config
- Integration tests asserting identical query behavior across both backends

### New Package

```
storage/
  sqlite/
    SQLiteStorageBackend.java
    SQLiteStorageFactory.java
    ConnectionPool.java       ← simple fixed-size connection pool
```

### Database Schema (per node, one SQLite file)

```sql
-- One table per collection
CREATE TABLE IF NOT EXISTS <collection_name> (
    id      TEXT    PRIMARY KEY,
    data    TEXT    NOT NULL,     -- full JSON document as text
    version INTEGER NOT NULL DEFAULT 1
);

-- Schema metadata table (shared across collections)
CREATE TABLE IF NOT EXISTS _schemas (
    collection  TEXT PRIMARY KEY,
    schema_json TEXT NOT NULL
);
```

### Implementation Notes

- Dependency: `org.xerial:sqlite-jdbc:3.x`
- All operations use `PreparedStatement` — no string concatenation in SQL
- Full scan: `SELECT id, data, version FROM <table>` — documents deserialized in Java, then filtered by `QueryExecutor`
- Writes wrapped in transactions for atomicity
- `WAL` journal mode enabled on open: `PRAGMA journal_mode=WAL` for better concurrent read performance
- `StorageConfig.basePath` is the path to the `.db` file (e.g. `/var/jsondb/data/node.db`)

### StorageConfig Selection

```java
// node.json
{
  "storage": "sqlite",           // "disk" | "sqlite"
  "dataDir": "/var/jsondb/data"
}
```

```java
public class StorageFactory {
    public static StorageBackend create(String type, String collection, StorageConfig config) {
        return switch (type) {
            case "disk"   -> new DiskStorageBackend(collection, config);
            case "sqlite" -> new SQLiteStorageBackend(collection, config);
            default       -> throw new IllegalArgumentException("Unknown backend: " + type);
        };
    }
}
```

### Milestone Checklist

- [ ] SQLite backend passes all same DML/DDL tests as disk backend
- [ ] WAL mode enabled, PRAGMA verified on connection open
- [ ] `_schemas` table persists collection schemas across restarts
- [ ] Connection pool handles concurrent requests without `SQLITE_BUSY` errors
- [ ] Config switch `"storage": "disk" | "sqlite"` works end-to-end

---

## Phase 2.5 — Write-Ahead Log (Disk Backend)

**Goal:** Make the disk backend crash-safe by logging every write intent before applying it to
storage. Each log entry carries a monotonic **LSN** (Log Sequence Number) that Phase 4 replication
will use to stream changes to replica nodes.

> SQLite already provides crash safety through its own WAL mode (`PRAGMA journal_mode=WAL`).
> This phase applies only to `DiskStorageBackend`.

### Deliverables

- `WalManager` — append, commit, and recover WAL entries
- `WalEntry` — serializable log record with LSN and commit status
- `DiskStorageBackend` updated to write through the WAL (log → apply → commit)
- Startup recovery: replay uncommitted entries before the node accepts requests
- WAL-aware `StorageBackend` interface extension (`long lastLsn()`, `List<WalEntry> entriesSince(long lsn)`)
  so Phase 4 can ask a node for its WAL tail

### New Package

```
storage/
  wal/
    WalManager.java       ← open, append, commit, recover, tail
    WalEntry.java         ← LSN + op + payload + committed flag
    WalRecovery.java      ← replays uncommitted entries on startup
```

### WAL File Layout

```
data/users/
  wal/
    wal.log               ← append-only; one JSON line per entry
  documents/
    <id>.json
```

A single `wal.log` per collection. Entries are never deleted mid-operation — the file is
periodically checkpointed (truncated) after all preceding entries are confirmed committed.

### WAL Entry Format

```json
{ "lsn": 42, "op": "insert", "collection": "users", "id": "u1", "data": "{...}", "ts": "2026-03-24T10:00:00Z", "committed": false }
{ "lsn": 42, "op": "insert", "collection": "users", "id": "u1", "data": "{...}", "ts": "2026-03-24T10:00:00Z", "committed": true  }
```

Two lines per operation: the intent record (`committed: false`) written before the apply, and
the commit record (`committed: true`) appended immediately after the document file is fsynced.

### Write Path (log-before-apply)

```
1. Append intent entry  (committed: false, lsn: N)  →  fsync wal.log
2. Write document file  (<id>.json.tmp → rename)
3. Append commit entry  (committed: true,  lsn: N)  →  fsync wal.log
```

If the process dies between steps 1 and 3, recovery sees an uncommitted entry and re-applies
the write on the next startup. Idempotent because the document file rename is atomic.

### Recovery Path (startup)

```java
public class WalRecovery {
    // Called by DiskStorageBackend.open() before the node joins the request loop
    public void recover(Path walFile, Path documentsDir) {
        // 1. Read all entries from wal.log
        // 2. For each LSN where intent exists but commit is missing:
        //    re-apply the write to the documents/ directory
        // 3. Write the commit record so subsequent starts skip it
        // 4. Checkpoint: truncate entries whose LSN ≤ lastCommittedLsn
    }
}
```

### WalManager API

```java
public class WalManager implements AutoCloseable {
    public WalManager(Path walFile);

    // Returns the LSN assigned to this entry
    long append(String op, String collection, String id, String dataJson) throws IOException;

    // Marks the given LSN as committed
    void commit(long lsn) throws IOException;

    // Returns the highest committed LSN (used by replication in Phase 4)
    long lastCommittedLsn();

    // Returns all committed entries with LSN > fromLsn (replication feed for Phase 4)
    List<WalEntry> committedEntriesSince(long fromLsn);

    // Truncates entries with LSN ≤ upToLsn from the head of the log
    void checkpoint(long upToLsn) throws IOException;

    @Override void close() throws IOException;
}
```

### Integration with DiskStorageBackend

`DiskStorageBackend` wraps every mutating call through `WalManager`:

```java
@Override
public void insert(Document document) throws StorageException {
    long lsn = wal.append("insert", collectionName, document.id(), document.toJson().toString());
    writeDocumentFile(document);   // atomic rename
    wal.commit(lsn);
}

@Override
public void update(Document document) throws StorageException {
    long lsn = wal.append("update", collectionName, document.id(), document.toJson().toString());
    writeDocumentFile(document);
    wal.commit(lsn);
}

@Override
public void delete(String id) throws StorageException {
    long lsn = wal.append("delete", collectionName, id, null);
    deleteDocumentFile(id);
    wal.commit(lsn);
}
```

Reads (`findById`, `findAll`) do not touch the WAL.

### StorageBackend Interface Extension

```java
public interface StorageBackend extends AutoCloseable {
    // ... existing methods ...

    // Returns the highest committed LSN on this backend.
    // Default: -1 (no WAL, e.g. SQLite backend — replication uses its own mechanism there).
    default long lastCommittedLsn() { return -1L; }

    // Returns committed WAL entries with LSN > fromLsn.
    // Default: empty list (SQLite backend or backends without WAL).
    default List<WalEntry> committedEntriesSince(long fromLsn) { return List.of(); }
}
```

### Connection to Phase 4 (Replication)

The WAL LSN becomes the **replication cursor**. In Phase 4:

- The coordinator tracks the `lastCommittedLsn` it has sent to each replica
- A new or recovering replica sends `"op": "walSync", "fromLsn": N` to the primary
- The primary replies with `committedEntriesSince(N)` — the replica replays those entries locally
- This replaces the hint-delivery mechanism for catching up lagging replicas

### Milestone Checklist

- [ ] `WalManager` appends, commits, and checkpoints entries correctly
- [ ] `DiskStorageBackend` wraps all mutating ops through `WalManager`
- [ ] Kill process between intent and commit → restart → document is present and uncorrupted
- [ ] Kill process after commit → restart → no duplicate apply
- [ ] `committedEntriesSince(lsn)` returns the correct tail for a given cursor
- [ ] WAL has no effect on read paths (findAll / findById unchanged)
- [ ] SQLite backend `lastCommittedLsn()` returns `-1` (unaffected)

---

## Phase 2.6 — LSM Tree Field Indexes

**Goal:** Speed up queries on declared indexed fields by maintaining a per-field, per-collection
LSM tree index backed by **RocksDB** (`org.rocksdb:rocksdbjni`, Apache 2.0 licensed). Equality and
range filters on indexed fields skip the full document scan entirely.

SQLite collections are unaffected — the SQLite backend delegates indexing to SQLite's own
`CREATE INDEX` mechanism.

### Deliverables

- `FieldIndex` interface — lookup by value, range scan, insert/update/delete hooks
- `RocksDbFieldIndex` — LSM-backed implementation using RocksDB column families
- `IndexManager` — owns all `FieldIndex` instances for a collection, wires them into the write path
- `DiskStorageBackend` updated to call `IndexManager` on every mutating operation
- `QueryExecutor` updated to check for an applicable index before falling back to a full scan
- Index rebuild on `open()` when the index directory is absent or stale
- `FieldDefinition` extended with `indexed: boolean`

### New Package

```
storage/
  index/
    FieldIndex.java             ← interface: lookup, range, onInsert, onUpdate, onDelete, rebuild
    RocksDbFieldIndex.java      ← one RocksDB column family per indexed field
    IndexManager.java           ← per-collection, owns all FieldIndex instances
    TypedKeyEncoder.java        ← encodes field values to byte-comparable keys (string, int, float)
```

### Dependency

```xml
<dependency>
    <groupId>org.rocksdb</groupId>
    <artifactId>rocksdbjni</artifactId>
    <version>9.x.x</version>
</dependency>
```

RocksDB is not an Apache Software Foundation project but ships under the **Apache 2.0 license**
and is the industry-standard embedded LSM tree for JVM applications.

### Schema Change — `indexed` flag

```java
public record FieldDefinition(
    FieldType type,
    boolean required,
    boolean unique,
    boolean indexed    // ← new: true = maintain an LSM index on this field
) {}
```

`unique: true` implies `indexed: true` automatically — unique constraint checks become O(1)
index lookups instead of full scans.

`createCollection` example:

```json
{
  "op": "createCollection",
  "collection": "users",
  "body": {
    "schema": {
      "fields": {
        "id":    { "type": "string",  "required": true,  "unique": true,  "indexed": true  },
        "email": { "type": "string",  "required": true,  "unique": true,  "indexed": true  },
        "age":   { "type": "integer", "required": false, "unique": false, "indexed": true  },
        "tags":  { "type": "array",   "required": false, "unique": false, "indexed": false }
      },
      "strict": false
    }
  }
}
```

### RocksDB Layout

One RocksDB instance per collection, stored alongside the WAL and document files:

```
data/users/
  wal/
    wal.log
  documents/
    <id>.json
  index/
    ← RocksDB directory (one column family per indexed field)
    CURRENT  MANIFEST  OPTIONS  *.sst  *.log
```

Each indexed field gets its own **column family** inside the single RocksDB instance.
Column family name = field name (e.g. `"age"`, `"email"`).

### Key Encoding

Keys must be **byte-comparable** for range scans to work correctly:

| Field type | Encoding |
|---|---|
| `STRING` | Raw UTF-8 bytes |
| `INTEGER` | 8-byte big-endian signed long (flip sign bit for correct ordering) |
| `FLOAT` | 8-byte IEEE 754 with sign-bit adjustment for ordering |
| `BOOLEAN` | 1 byte: `0x00` = false, `0x01` = true |

```java
public class TypedKeyEncoder {
    public static byte[] encode(FieldType type, Object value);
    public static Object decode(FieldType type, byte[] key);
}
```

### Index Value Format

The value stored for each key is a **sorted JSON array of document IDs**:

```
key:   encode(INTEGER, 30)
value: ["u1", "u7", "u42"]
```

For `unique: true` fields the array always has at most one entry — the constraint is enforced
by checking whether the key already exists in RocksDB before inserting.

### FieldIndex Interface

```java
public interface FieldIndex extends AutoCloseable {
    String fieldName();

    // Point lookup — returns all doc IDs with this exact value
    List<String> lookup(Object value) throws StorageException;

    // Range scan — returns all doc IDs where fieldValue is in [from, to] (inclusive, nullable)
    List<String> range(Object from, Object to) throws StorageException;

    // Maintenance — called by DiskStorageBackend on every write
    void onInsert(Document doc) throws StorageException;
    void onUpdate(Document oldDoc, Document newDoc) throws StorageException;
    void onDelete(Document doc) throws StorageException;

    // Called on open() if index is empty or schema changed — full rebuild from docs
    void rebuild(List<Document> allDocuments) throws StorageException;
}
```

### IndexManager

```java
public class IndexManager implements AutoCloseable {
    // Opens (or creates) the RocksDB instance and one CF per indexed field
    public IndexManager(Path indexDir, CollectionSchema schema);

    // Returns the FieldIndex for a given field, or empty if field is not indexed
    public Optional<FieldIndex> indexFor(String fieldName);

    // Convenience: propagate a write event to all relevant indexes
    public void onInsert(Document doc) throws StorageException;
    public void onUpdate(Document oldDoc, Document newDoc) throws StorageException;
    public void onDelete(Document doc) throws StorageException;

    // Called on open when index dir is missing or schema version changed
    public void rebuildAll(List<Document> allDocuments) throws StorageException;

    @Override public void close();
}
```

### Write Path (with WAL + Index)

```
1. WAL intent     (committed: false, lsn: N)      →  fsync
2. Write document file  (<id>.json.tmp → rename)
3. WAL commit     (committed: true,  lsn: N)       →  fsync
4. IndexManager.onInsert / onUpdate / onDelete     ← RocksDB write (atomic per CF)
```

Index updates happen **after** WAL commit. If the process crashes between step 3 and 4,
WAL recovery replays the write through `StorageBackend.insert/update/delete`, which triggers
step 4 again — making index recovery automatic and requiring no separate WAL for the index.

### QueryExecutor — Index-Aware Planning

`QueryExecutor` inspects the filter before doing a full scan:

```java
public List<Document> execute(QueryPlan plan, StorageBackend storage, IndexManager indexes) {
    Optional<IndexScan> scan = IndexedQueryPlanner.plan(plan.filter(), indexes);

    Stream<Document> docStream;
    if (scan.isPresent()) {
        // Fast path: fetch only the candidate doc IDs from the index
        List<String> candidateIds = scan.get().execute();
        docStream = candidateIds.stream()
            .map(id -> storage.findById(id))
            .filter(Optional::isPresent)
            .map(Optional::get);
    } else {
        // Slow path: full scan
        docStream = storage.findAll().stream();
    }

    return docStream
        .filter(doc -> plan.filter().matches(doc))   // re-check (handles multi-field filters)
        .sorted(plan.sort().comparator())
        .skip(plan.offset())
        .limit(plan.limit() > 0 ? plan.limit() : Long.MAX_VALUE)
        .map(doc -> plan.projection().apply(doc))
        .collect(toList());
}
```

`IndexedQueryPlanner` handles:

| Filter | Index strategy |
|---|---|
| `{ "age": 30 }` / `{ "age": { "$eq": 30 } }` | Point lookup on `age` index |
| `{ "age": { "$gt": 18, "$lte": 65 } }` | Range scan on `age` index |
| `{ "email": { "$eq": "x@y.com" } }` | Point lookup on `email` index |
| `{ "$and": [{"age":{"$gte":18}}, {"role":"admin"}] }` | Index the most selective field; filter rest in-memory |
| `{ "tags": { "$contains": "admin" } }` | No index (array membership, full scan) |

### SQLite Backend — Native Indexes

`SQLiteStorageBackend` delegates to SQLite:

```java
// Called when schema declares indexed: true on a field
void ensureIndex(String fieldName) {
    execute("CREATE INDEX IF NOT EXISTS idx_" + collectionName + "_" + fieldName
          + " ON " + collectionName + " (json_extract(data, '$." + fieldName + "'))");
}
```

`IndexManager` is not used for the SQLite backend. `QueryExecutor` still applies its post-fetch
in-memory filter regardless of backend — SQLite uses its index internally during `SELECT`.

### Milestone Checklist

- [ ] `FieldDefinition.indexed` round-trips through `createCollection` and schema persistence
- [ ] `RocksDbFieldIndex` point lookup returns correct doc IDs for string, integer, float fields
- [ ] `RocksDbFieldIndex` range scan returns correct doc IDs in sorted order
- [ ] `IndexManager.rebuildAll` produces identical results to a fresh index built from inserts
- [ ] Crash after WAL commit but before index update → index is rebuilt correctly on recovery
- [ ] `QueryExecutor` uses the index path for `$eq` and `$gt`/`$gte`/`$lt`/`$lte` filters
- [ ] `QueryExecutor` falls back to full scan when no applicable index exists
- [ ] Unique constraint enforcement uses index lookup (O(1)) instead of full scan
- [ ] `dropCollection` tears down `IndexManager` and deletes the RocksDB directory
- [ ] SQLite backend creates a `json_extract`-based SQL index for `indexed: true` fields

---

## Phase 2.7 — Embedded Web UI

**Goal:** Ship a React management console bundled inside the server JAR. A Javalin HTTP server
starts alongside the existing TCP server in the same JVM process. The UI talks to a REST API
layer that delegates directly to the existing `DDLHandler` and `DMLHandler` — no wire encoding
overhead, no separate process.

### Deliverables

- Javalin HTTP server embedded in `Main`, configurable port (default `8080`)
- REST API that exposes all DDL/DML operations plus WAL tail, index info, and metrics
- React + Vite frontend with full collection management, a query editor, schema/index viewer,
  WAL tail, metrics dashboard, and cluster topology panel
- `frontend-maven-plugin` wires the React build into `mvn package` — output lands in
  `src/main/resources/ui/` and is served from the classpath

### New Packages & Files

```
ui/                                 ← React app root (project root)
  src/
    api/
      client.js                     ← fetch wrapper with base URL + error handling
    components/
      layout/
        Sidebar.jsx
        TopBar.jsx
      collections/
        CollectionList.jsx           ← list + create + drop collections
        CollectionBrowser.jsx        ← paginated document table with filter bar
        DocumentViewer.jsx           ← single document JSON viewer / inline editor
      query/
        QueryEditor.jsx              ← raw JSON query textarea + results panel
      schema/
        SchemaViewer.jsx             ← field table: name, type, required, unique, indexed
        IndexViewer.jsx              ← index list per collection + rebuild trigger
      wal/
        WalTail.jsx                  ← last N WAL entries, auto-refresh toggle
      metrics/
        MetricsDashboard.jsx         ← request rate, latency, doc counts, uptime
      cluster/
        ClusterTopology.jsx          ← node cards: id, status, LSN, last seen
    pages/
      CollectionsPage.jsx
      CollectionDetailPage.jsx
      QueryPage.jsx
      WalPage.jsx
      MetricsPage.jsx
      ClusterPage.jsx
    App.jsx
    main.jsx
    router.jsx
  package.json
  vite.config.js
  tailwind.config.js

src/main/java/jsondb/
  http/
    HttpServer.java                  ← Javalin lifecycle, mounts static files + routes
    RestApiRouter.java               ← route definitions, wires handlers
    handler/
      CollectionApiHandler.java      ← DDL: list, create, drop, schema
      DocumentApiHandler.java        ← DML: find, insert, update, delete
      QueryApiHandler.java           ← raw query passthrough
      IndexApiHandler.java           ← list indexes, trigger rebuild
      WalApiHandler.java             ← WAL tail
      MetricsApiHandler.java         ← metrics snapshot
      ClusterApiHandler.java         ← member table from GossipMembership (null-safe for Phase <3)
```

### Dependencies

```xml
<!-- Javalin — lightweight HTTP server (Apache 2.0) -->
<dependency>
    <groupId>io.javalin</groupId>
    <artifactId>javalin</artifactId>
    <version>6.x.x</version>
</dependency>

<!-- Frontend build wired into Maven lifecycle -->
<plugin>
    <groupId>com.github.eirslett</groupId>
    <artifactId>frontend-maven-plugin</artifactId>
    <version>1.15.x</version>
    <configuration>
        <workingDirectory>ui</workingDirectory>
        <installDirectory>target/node</installDirectory>
    </configuration>
    <executions>
        <execution>
            <id>install-node-npm</id>
            <goals><goal>install-node-and-npm</goal></goals>
            <configuration><nodeVersion>v22.x.x</nodeVersion></configuration>
        </execution>
        <execution>
            <id>npm-install</id>
            <goals><goal>npm</goal></goals>
        </execution>
        <execution>
            <id>npm-build</id>
            <goals><goal>npm</goal></goals>
            <phase>generate-resources</phase>
            <configuration>
                <arguments>run build -- --outDir ../src/main/resources/ui</arguments>
            </configuration>
        </execution>
    </executions>
</plugin>
```

### Frontend Stack

| Concern | Library |
|---|---|
| Build | Vite |
| UI framework | React 18 |
| Routing | React Router v6 |
| Styling | Tailwind CSS |
| Data fetching | TanStack Query (react-query) |
| JSON editor | `@monaco-editor/react` (for query editor + document viewer) |
| Charts (metrics) | Recharts |

### REST API

All routes prefixed `/api`. All request/response bodies are JSON.

#### Collections

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/collections` | List all collection names and doc counts |
| `POST` | `/api/collections` | Create collection (body: schema) |
| `DELETE` | `/api/collections/:name` | Drop collection |
| `GET` | `/api/collections/:name/schema` | Get schema for collection |

#### Documents

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/collections/:name/documents` | Find docs — query params: `filter`, `sort`, `limit`, `offset`, `projection` |
| `POST` | `/api/collections/:name/documents` | Insert document |
| `PUT` | `/api/collections/:name/documents/:id` | Update document (body: patch) |
| `DELETE` | `/api/collections/:name/documents/:id` | Delete document |

#### Query

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/collections/:name/query` | Run a raw find body (same JSON as the wire protocol `find` body) |

#### Indexes

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/collections/:name/indexes` | List all indexes: field name, type, entry count |
| `POST` | `/api/collections/:name/indexes/rebuild` | Trigger full index rebuild for the collection |

#### WAL

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/collections/:name/wal?limit=100` | Last N WAL entries (disk backend only; returns `[]` for SQLite) |

#### Metrics & Cluster

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/metrics` | Same payload as `getMetrics` wire op |
| `GET` | `/api/cluster` | Node list with id, status, LSN, last-seen (returns single-node stub pre-Phase 3) |

### HttpServer Integration

`Main.java` starts both servers sequentially:

```java
public class Main {
    public static void main(String[] args) throws Exception {
        NodeConfig config = NodeConfig.load(args[0]);
        Database database = new Database(config);

        TcpServer tcpServer = new TcpServer(config, database);
        HttpServer httpServer = new HttpServer(config, database);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            tcpServer.stop();
            httpServer.stop();
        }));

        tcpServer.start();     // blocks on accept loop in background thread
        httpServer.start();    // blocks main thread
    }
}
```

`HttpServer` serves the React SPA from classpath and mounts the API routes:

```java
public class HttpServer {
    public void start() {
        Javalin app = Javalin.create(cfg -> {
            cfg.staticFiles.add("/ui", Location.CLASSPATH);
            cfg.staticFiles.enableWebjars();
            cfg.router.apiBuilder(() -> RestApiRouter.mount(database));
        });

        // SPA fallback: unknown paths return index.html (React Router handles client-side routing)
        app.error(404, ctx -> {
            if (!ctx.path().startsWith("/api")) {
                ctx.result(getClass().getResourceAsStream("/ui/index.html"))
                   .contentType("text/html");
            }
        });

        app.start(config.httpPort());
    }
}
```

### UI Pages

#### Collections Page (`/`)
- Sidebar lists all collections with document counts
- "New Collection" button opens a schema builder form (field rows: name, type, required, unique, indexed toggles)
- Drop button with confirmation dialog

#### Collection Detail Page (`/collections/:name`)
- Tabs: **Browse**, **Query**, **Schema**, **Indexes**, **WAL**
- **Browse tab:** paginated table of documents, filter bar at the top, click a row to open `DocumentViewer` (Monaco JSON editor for inline edits), delete button per row
- **Query tab:** `QueryEditor` — Monaco editor pre-filled with a find body template, Run button, results rendered as a table or raw JSON toggle
- **Schema tab:** `SchemaViewer` — read-only field table
- **Indexes tab:** `IndexViewer` — field name, entry count, "Rebuild" button
- **WAL tab:** `WalTail` — last 100 entries in a scrollable table, auto-refresh every 2s toggle

#### Metrics Page (`/metrics`)
- Cards: total documents, collections, uptime, storage backend
- Line charts (Recharts): requests/sec and avg read/write latency over a 60s rolling window
- Polling interval: 5s via TanStack Query `refetchInterval`

#### Cluster Page (`/cluster`)
- Node cards showing: node ID, status badge (ALIVE/SUSPECT/DEAD), last committed LSN, last-seen timestamp
- Gracefully shows a "single-node mode" banner when running pre-Phase 3

### Development Workflow

For local UI development without rebuilding the JAR on every change:

```bash
# Terminal 1 — run the Java server
mvn package -DskipTests && java -jar target/simpledb.jar config/node.json

# Terminal 2 — Vite dev server with proxy
cd ui && npm run dev
# vite.config.js proxies /api/* to http://localhost:8080
```

`vite.config.js`:

```js
export default {
  server: {
    proxy: {
      '/api': 'http://localhost:8080'
    }
  },
  build: {
    outDir: '../src/main/resources/ui'
  }
}
```

### Configuration

```json
{
  "httpPort": 8080,
  "ui": {
    "enabled": true,
    "corsOrigins": ["http://localhost:5173"]
  }
}
```

`ui.enabled: false` skips starting `HttpServer` entirely (useful for headless production nodes).

### Milestone Checklist

- [ ] `mvn package` runs `npm install` + `npm run build` and bundles the React app into the JAR
- [ ] `HttpServer` starts on `httpPort`, serves `index.html` for all non-`/api` paths
- [ ] Collections page lists all collections with document counts, create and drop work
- [ ] Browse tab paginates documents, filter bar narrows results, inline document edit saves via PUT
- [ ] Query editor runs a raw find body and renders results
- [ ] Schema tab shows field definitions including `indexed` flag
- [ ] Index viewer shows entry counts, rebuild triggers `POST /api/collections/:name/indexes/rebuild`
- [ ] WAL tab shows last 100 entries for disk backend, shows empty state for SQLite
- [ ] Metrics page polls and renders request rate + latency charts
- [ ] Cluster page shows single-node stub without errors pre-Phase 3
- [ ] `ui.enabled: false` starts server without `HttpServer`
- [ ] Vite dev proxy works: `npm run dev` hot-reloads against a running Java server

---

## Phase 3 — Distributed Membership & Partitioning

**Goal:** Multiple nodes form a cluster. Each node knows about all others via gossip. Requests that
belong to a different node are transparently forwarded. No replication yet — each document lives on
exactly one node.

### Deliverables

- Gossip-based cluster membership with failure detection
- Consistent hash ring for partition routing
- Request forwarding (proxy to correct node over TCP)
- Updated `RequestRouter` to check partition ownership before local execution

### New Packages

```
distributed/
  membership/
    NodeAddress.java
    NodeState.java          ← ALIVE | SUSPECT | DEAD, generation, version
    GossipMembership.java
    GossipMessage.java
  ring/
    ConsistentHashRing.java
    VirtualNode.java
  partition/
    PartitionRouter.java
    NodeForwarder.java      ← forwards Request to a remote node over TCP
```

### Gossip Protocol

Each node maintains a member table: `Map<NodeId, NodeState>`.

**Heartbeat loop** (every `GOSSIP_INTERVAL_MS`, default 1000ms):

1. Increment own `version` counter
2. Select K random peers (K=3 by default) from the member table
3. Send them your full member table as a `gossipSync` message
4. On receive: merge — for each node entry, keep the one with the higher `version`

**Failure detection:**

| Threshold | Action |
|---|---|
| No heartbeat advance for `SUSPECT_THRESHOLD_MS` (5s) | Mark node `SUSPECT` |
| Still no advance after `DEAD_THRESHOLD_MS` (15s) | Mark node `DEAD`, remove from hash ring |
| Node resumes sending heartbeats | Restore to `ALIVE` if generation ≥ current |

**Gossip message format (JSON, sent as a regular TCP wire frame):**

```json
{
  "op": "gossipSync",
  "from": "node-1:5001",
  "members": [
    { "id": "node-1:5001", "status": "ALIVE", "generation": 1, "version": 42 },
    { "id": "node-2:5002", "status": "ALIVE", "generation": 1, "version": 38 },
    { "id": "node-3:5003", "status": "SUSPECT","generation": 1, "version": 19 }
  ]
}
```

### Consistent Hash Ring

```java
public class ConsistentHashRing {
    private final TreeMap<Long, NodeAddress> ring;
    private static final int VIRTUAL_NODES = 150;  // per physical node

    public void addNode(NodeAddress node);
    public void removeNode(NodeAddress node);

    // Returns primary node for a partition key
    public NodeAddress getPrimary(String partitionKey);

    // Returns primary + (replicationFactor-1) successor nodes (used in Phase 4)
    public List<NodeAddress> getReplicas(String partitionKey, int replicationFactor);

    // Hash function: MurmurHash3 (128-bit, take lower 64 bits)
    private long hash(String key);
}
```

**Partition key strategy (Phase 3):** hash the collection name — entire collection lives on one node.
Document-level partitioning (hash document `id`) is introduced in Phase 5 for large collections.

### Request Forwarding

```java
public class RequestRouter {
    public Response dispatch(Request request) {
        NodeAddress owner = partitionRouter.ownerOf(request.collection());

        if (!owner.isLocal(selfAddress)) {
            // Transparent proxy: forward and return remote response
            return nodeForwarder.forward(owner, request);
        }

        return switch (request.op()) {
            case "createCollection", "dropCollection" -> ddl.handle(request);
            default -> dml.handle(request);
        };
    }
}
```

DDL operations (`createCollection`, `dropCollection`) are broadcast to **all known nodes** so every
node maintains a complete schema registry. DML operations are routed to the owning node only.

### Seed-based Bootstrap

A new node starts with a list of seed node addresses from config. On startup:

1. Connect to each seed and send a `gossipSync` with only self in the member list
2. Seeds respond with their full member table
3. Node merges the received member table — now it knows the full cluster
4. Node adds itself to the hash ring and gossip loop begins

### Milestone Checklist

- [ ] Two nodes form a cluster via seed configuration
- [ ] Gossip converges (all nodes have the same member table within ~3s)
- [ ] `SUSPECT` / `DEAD` transitions trigger hash ring updates
- [ ] Insert to node A of a collection owned by node B is forwarded transparently
- [ ] Find to node A of a collection owned by node B returns correct results
- [ ] `createCollection` broadcast reaches all nodes
- [ ] Node restart recovers membership within one gossip round

---

## Phase 4 — Replication & Fault Tolerance

**Goal:** Each document is stored on R nodes (default R=3). Writes require W acknowledgements
(default W=2). Reads consult R_read nodes (default R_read=2). The cluster survives the loss of
`floor(R/2)` nodes without data loss or downtime. Hinted handoff delivers missed writes when a
node recovers.

### Deliverables

- `ReplicationCoordinator` — quorum write and quorum read
- `HintedHandoffStore` — stores writes destined for down nodes
- Hint delivery on node recovery (detected via gossip `ALIVE` transition)
- Last-write-wins conflict resolution using `_version` and `_updatedAt`

### New Packages

```
distributed/
  replication/
    ReplicationCoordinator.java
    ReplicaRequest.java
    QuorumResult.java
  partition/
    HintedHandoffStore.java     ← persists hints to disk/sqlite
```

### Quorum Write Flow

```
Client → Coordinator Node (the node that received the request)
  │
  ├─► Replica Node 1  ──► ACK
  ├─► Replica Node 2  ──► ACK        ← writeQuorum (2) reached → return success to client
  └─► Replica Node 3  ──► TIMEOUT    ← store hint for node 3, deliver when it recovers
```

```java
public class ReplicationCoordinator {
    private final int replicationFactor;  // default 3
    private final int writeQuorum;        // default 2 (floor(R/2) + 1)
    private final int readQuorum;         // default 2

    public InsertResult replicatedInsert(Request request, List<NodeAddress> replicas) {
        // Send to all replicas in parallel (CompletableFuture)
        // Wait for writeQuorum successes with a timeout
        // Store hints for any replicas that didn't respond
    }

    public List<Document> replicatedFind(Request request, List<NodeAddress> replicas) {
        // Send to readQuorum replicas
        // Merge results: last-write-wins per document id (highest _version wins)
    }
}
```

### Hinted Handoff

```java
public class HintedHandoffStore {
    // Called when a replica node is unreachable during a write
    void storeHint(NodeAddress targetNode, Request failedWrite);

    // Called when gossip detects targetNode transitions DEAD → ALIVE
    List<Request> drainHints(NodeAddress targetNode);

    // Hints persisted locally so they survive coordinator crashes
    // Storage: a dedicated hints/ directory (disk) or _hints table (sqlite)
}
```

**Hint delivery trigger:** `GossipMembership` fires a `NodeRecoveredEvent` when a node transitions
from `DEAD` or `SUSPECT` back to `ALIVE`. `HintedHandoffStore` subscribes to this event and
replays stored hints to the recovered node.

### Conflict Resolution

Every document carries server-managed metadata set on every write:

```json
{
  "id": "u1",
  "_version":   7,
  "_updatedAt": "2026-03-22T14:00:00Z",
  "email": "alice@example.com"
}
```

- `_version`: monotonic integer, incremented on every update at the coordinator before replication
- `_updatedAt`: UTC timestamp set at the coordinator

On quorum read divergence (two replicas return different versions of the same document):
→ Keep the document with the highest `_version`. If equal (clock skew), keep higher `_updatedAt`.

### Inter-Node Replication Protocol

Replication uses the same wire framing as client requests, with additional ops:

| Op | Description |
|---|---|
| `replicate` | Coordinator sends a write to a replica node |
| `forward` | Transparent proxy of a full client request to owning node |
| `gossipSync` | Gossip heartbeat and member table exchange |
| `hintDeliver` | Coordinator delivers stored hints to a recovered node |

```json
{
  "op": "replicate",
  "collection": "users",
  "body": {
    "action": "insert",
    "document": { "id": "u1", "_version": 1, ... }
  }
}
```

### Milestone Checklist

- [ ] 3-node cluster: insert reaches 3 replicas, 2 ACKs return success
- [ ] 3-node cluster: kill 1 node → inserts and finds still succeed (quorum of 2)
- [ ] Hints stored for the dead node during its outage
- [ ] Dead node recovers → hints delivered → data consistent across all 3 nodes
- [ ] Read quorum returns the document with the highest `_version` on divergence
- [ ] `_version` and `_updatedAt` set by coordinator, not client

---

## Phase 5 — Hardening & Production Readiness

**Goal:** Make the database safe, observable, and operationally manageable. Address crash recovery,
performance bottlenecks (full-scan, no indexes), and operational concerns (node join/leave without
downtime).

### Deliverables

#### 5a — WAL Checkpoint Tuning & Metrics

WAL crash safety was introduced in Phase 2.5. Phase 5 focuses on operational concerns:

- Expose `lastCommittedLsn` and WAL file size in the `getMetrics` response
- Configurable checkpoint interval (`walCheckpointIntervalMs`) to control log growth
- Log rotation: when `wal.log` exceeds a configurable size limit, roll to a new segment and
  delete fully checkpointed segments

#### 5b — In-Memory Indexes

Reduce full-scan cost for high-cardinality lookups on declared `unique: true` fields.

```java
public class CollectionIndex {
    // Hash index: field value → document id
    private final Map<String, String> hashIndex;

    // Built on startup by scanning all documents
    void build(StorageBackend storage, String fieldName);

    // Maintained on every insert/update/delete
    void onInsert(Document doc, String fieldName);
    void onUpdate(Document oldDoc, Document newDoc, String fieldName);
    void onDelete(Document doc, String fieldName);

    Optional<String> lookup(String fieldValue);  // returns document id
}
```

`QueryExecutor` checks if a filter is an equality condition on an indexed field — if so, does a
direct index lookup instead of a full scan.

#### 5c — Document-Level Partitioning

Distribute documents within a collection across all nodes (not just the collection across nodes).

- Partition key: document `id`
- `PartitionRouter` routes each DML operation to the node(s) that own that specific `id`
- `find` without an `id` filter: scatter-gather — coordinator sends the query to all nodes,
  collects results, merges, sorts, and applies `limit`/`offset` at the coordinator

#### 5d — Graceful Node Join / Leave

**Node join:**
1. New node announces itself via gossip to seeds
2. Ring is updated: the new node claims tokens (virtual nodes) from existing nodes
3. Existing owners stream their documents for the claimed token ranges to the new node
4. New node marks itself `READY` in gossip once data transfer completes

**Node leave (planned shutdown):**
1. Node marks itself `LEAVING` in gossip
2. Transfers ownership of its tokens to successor nodes
3. Once transfer confirmed, node marks itself `LEFT` and stops accepting requests

#### 5e — Metrics Endpoint

A special TCP op `getMetrics` (or optionally a minimal HTTP endpoint) returns:

```json
{
  "op": "getMetrics",
  "body": {
    "collections": 5,
    "totalDocuments": 142300,
    "storageBackend": "sqlite",
    "clusterSize": 3,
    "liveNodes": 3,
    "uptime": "14h32m",
    "requestsPerSecond": 820,
    "avgReadLatencyMs": 3.2,
    "avgWriteLatencyMs": 5.1,
    "pendingHints": 0
  }
}
```

#### 5f — Client Library

A thin Java client that hides framing and retry logic:

```java
JsonDbClient client = JsonDbClient.connect("node-1:5001", "node-2:5002");

client.collection("users")
      .find(Filter.gte("age", 25).and(Filter.eq("role", "admin")))
      .sort("age", SortDirection.ASC)
      .limit(10)
      .execute();

client.collection("users")
      .insert(Map.of("id", "u1", "email", "alice@example.com", "age", 30));
```

- Connects to any node in the seed list; retries on failure
- Maintains a connection pool (one connection per node)
- Re-reads cluster topology from gossip responses automatically

### Milestone Checklist

- [ ] WAL checkpoint interval is configurable; log does not grow unboundedly
- [ ] WAL file size and `lastCommittedLsn` appear in `getMetrics`
- [ ] Index lookup: equality filter on `unique` field does not full-scan
- [ ] Document-level partitioning: 1000 docs distributed evenly across 3 nodes
- [ ] Scatter-gather find returns correct merged, sorted, paginated results
- [ ] Node join: new node receives transferred data and serves requests
- [ ] Node leave: graceful shutdown transfers data, no data loss
- [ ] `getMetrics` returns live cluster stats
- [ ] Client library retries on node failure and reconnects automatically

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────┐
│                            TCP SERVER LAYER                              │
│                                                                          │
│   TcpServer ──► ConnectionHandler (per thread)                          │
│                       │                                                  │
│                   WireCodec (frame read/write)                           │
│                       │                                                  │
│                   RequestRouter ──► DDLHandler / DMLHandler              │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────────┐
│                         DISTRIBUTED LAYER                                │
│                                                                          │
│   PartitionRouter ──► ConsistentHashRing                                │
│        │                     ▲                                           │
│        │               GossipMembership (failure detection)             │
│        │                                                                 │
│   ReplicationCoordinator (quorum write/read)                            │
│        │                                                                 │
│   HintedHandoffStore (missed-write buffer)                              │
│        │                                                                 │
│   NodeForwarder (proxy request to remote node)                          │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────────┐
│                           CORE ENGINE                                    │
│                                                                          │
│   CollectionEngine                                                       │
│        │                                                                 │
│        ├── SchemaRegistry / SchemaValidator                             │
│        ├── QueryParser  ──► QueryPlan                                   │
│        └── QueryExecutor (in-memory filter, sort, project, paginate)    │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────────┐
│                          STORAGE LAYER                                   │
│                                                                          │
│   StorageBackend (interface)                                             │
│        ├── DiskStorageBackend   (one JSON file per document)            │
│        └── SQLiteStorageBackend (one table per collection)              │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## Wire Protocol

### Frame Format

Every message over TCP is a length-prefixed binary frame:

```
┌────────────────┬──────────────┬──────────────────────────────────┐
│  Magic (2B)    │  Length (4B) │  Payload (N bytes, UTF-8 JSON)   │
│  0xDB  0x01    │  big-endian  │                                  │
└────────────────┴──────────────┴──────────────────────────────────┘
```

- **Magic bytes** `0xDB 0x01`: detect wrong-port connections and protocol version mismatch early
- **Length**: unsigned 32-bit big-endian integer; max payload 64 MB
- **Payload**: always a JSON document encoded as UTF-8

### Request Envelope

```json
{
  "requestId":  "550e8400-e29b-41d4-a716-446655440000",
  "op":         "<operation>",
  "collection": "<collection-name>",
  "body":       { }
}
```

### Response Envelope

```json
{
  "requestId": "550e8400-e29b-41d4-a716-446655440000",
  "status":    "ok",
  "body":      { },
  "error":     null
}
```

On error:
```json
{
  "requestId": "550e8400-e29b-41d4-a716-446655440000",
  "status":    "error",
  "body":      null,
  "error": {
    "code":    "SCHEMA_VIOLATION",
    "message": "field 'email' is required"
  }
}
```

### Error Codes

| Code | Meaning |
|---|---|
| `SCHEMA_VIOLATION` | Document fails schema validation |
| `DUPLICATE_KEY` | Unique field constraint violated |
| `COLLECTION_NOT_FOUND` | Operation on non-existent collection |
| `COLLECTION_EXISTS` | createCollection with a name already in use |
| `INVALID_QUERY` | Malformed filter or query body |
| `STORAGE_ERROR` | Backend I/O failure |
| `NODE_UNAVAILABLE` | Forwarded node unreachable |
| `QUORUM_FAILURE` | Could not reach writeQuorum or readQuorum replicas |

---

## Query Language Reference

### DDL Operations

#### createCollection

```json
{
  "op": "createCollection",
  "collection": "users",
  "body": {
    "schema": {
      "fields": {
        "id":    { "type": "string",  "required": true,  "unique": true  },
        "email": { "type": "string",  "required": true,  "unique": true  },
        "age":   { "type": "integer", "required": false, "unique": false },
        "tags":  { "type": "array",   "required": false, "unique": false }
      },
      "strict": false
    }
  }
}
```

- `strict: true` — reject documents containing fields not declared in the schema
- `strict: false` — schema defines minimum contract; extra fields are allowed

**Field types:** `string`, `integer`, `float`, `boolean`, `array`, `object`

#### dropCollection

```json
{
  "op": "dropCollection",
  "collection": "users",
  "body": {}
}
```

---

### DML Operations

#### insert

```json
{
  "op": "insert",
  "collection": "users",
  "body": {
    "document": {
      "id": "u1",
      "email": "alice@example.com",
      "age": 30,
      "tags": ["admin", "moderator"]
    }
  }
}
```

Response body: `{ "insertedId": "u1" }`

---

#### find

```json
{
  "op": "find",
  "collection": "users",
  "body": {
    "filter":     { "age": { "$gte": 25 }, "tags": { "$contains": "admin" } },
    "projection": { "include": ["id", "email", "age"] },
    "sort":       { "field": "age", "direction": "asc" },
    "limit":      10,
    "offset":     0
  }
}
```

- `filter`: omit to return all documents
- `projection.include`: list of fields to return; omit to return all fields
- `sort.direction`: `"asc"` or `"desc"`
- `limit`: 0 means no limit

Response body: `{ "documents": [ {...}, {...} ], "count": 2 }`

---

#### update

```json
{
  "op": "update",
  "collection": "users",
  "body": {
    "filter": { "id": "u1" },
    "patch": {
      "$set":   { "age": 31, "status": "active" },
      "$unset": ["temporaryField"],
      "$inc":   { "loginCount": 1 },
      "$push":  { "tags": "verified" },
      "$pull":  { "tags": "pending" }
    },
    "multi": false
  }
}
```

- `multi: false` — update first matching document only
- `multi: true` — update all matching documents

Response body: `{ "matchedCount": 1, "modifiedCount": 1 }`

---

#### delete

```json
{
  "op": "delete",
  "collection": "users",
  "body": {
    "filter": { "id": "u1" },
    "multi":  false
  }
}
```

- `multi: false` — delete first matching document only
- `multi: true` — delete all matching documents

Response body: `{ "deletedCount": 1 }`

---

### Filter Operators

| Operator | Type | Description | Example |
|---|---|---|---|
| *(bare value)* | equality | Shorthand for `$eq` | `"age": 30` |
| `$eq` | equality | Equal | `"age": { "$eq": 30 }` |
| `$ne` | equality | Not equal | `"status": { "$ne": "inactive" }` |
| `$gt` | comparison | Greater than | `"age": { "$gt": 18 }` |
| `$gte` | comparison | Greater than or equal | `"age": { "$gte": 18 }` |
| `$lt` | comparison | Less than | `"price": { "$lt": 100 }` |
| `$lte` | comparison | Less than or equal | `"price": { "$lte": 99 }` |
| `$in` | set | Value is in list | `"role": { "$in": ["admin", "mod"] }` |
| `$nin` | set | Value is not in list | `"role": { "$nin": ["banned"] }` |
| `$contains` | array | Array field contains value | `"tags": { "$contains": "admin" }` |
| `$exists` | presence | Field is present / absent | `"phone": { "$exists": false }` |
| `$regex` | pattern | Regex match | `"email": { "$regex": ".*@corp\\.com" }` |
| `$and` | logical | All conditions must match | `"$and": [{"age":{"$gte":18}}, {"active":true}]` |
| `$or` | logical | Any condition must match | `"$or": [{"role":"admin"}, {"role":"mod"}]` |
| `$not` | logical | Condition must not match | `"$not": { "age": { "$lt": 18 } }` |

### Update Operators

| Operator | Description | Example |
|---|---|---|
| `$set` | Set field to value | `"$set": { "age": 31 }` |
| `$unset` | Remove fields | `"$unset": ["tempField", "oldField"]` |
| `$inc` | Increment numeric field | `"$inc": { "views": 1 }` |
| `$push` | Append value to array | `"$push": { "tags": "verified" }` |
| `$pull` | Remove value from array | `"$pull": { "tags": "pending" }` |

---

## Configuration Reference

### node.json

```json
{
  "nodeId":     "node-1",
  "bindHost":   "0.0.0.0",
  "tcpPort":    5001,
  "gossipPort": 5002,
  "dataDir":    "/var/jsondb/data",
  "storage":    "disk",

  "server": {
    "threadPoolSize":    32,
    "connectionTimeout": 30000,
    "maxPayloadBytes":   67108864
  },

  "cluster": {
    "seeds":             ["node-2:5002", "node-3:5002"],
    "replicationFactor": 3,
    "writeQuorum":       2,
    "readQuorum":        2,
    "gossipIntervalMs":  1000,
    "suspectThresholdMs": 5000,
    "deadThresholdMs":   15000,
    "virtualNodes":      150
  }
}
```

| Field | Default | Description |
|---|---|---|
| `nodeId` | required | Unique identifier for this node |
| `tcpPort` | `5001` | Port for client and inter-node TCP connections |
| `gossipPort` | `5002` | Port for gossip heartbeat messages |
| `storage` | `"disk"` | Storage backend: `"disk"` or `"sqlite"` |
| `dataDir` | required | Root directory for all data (disk) or path to `.db` file (sqlite) |
| `threadPoolSize` | `32` | Max concurrent connections |
| `replicationFactor` | `3` | Number of replicas per document/collection |
| `writeQuorum` | `2` | Minimum replica ACKs required for write success |
| `readQuorum` | `2` | Number of replicas consulted on read |
| `virtualNodes` | `150` | Virtual nodes per physical node in the hash ring |
| `gossipIntervalMs` | `1000` | Milliseconds between gossip rounds |
| `suspectThresholdMs` | `5000` | Milliseconds of silence before marking a node SUSPECT |
| `deadThresholdMs` | `15000` | Milliseconds of silence before marking a node DEAD |
