# JsonDB

A document-oriented JSON database built from scratch in Java — single-node or fully distributed, with a TCP wire protocol, REST API, embedded Web UI, Write-Ahead Log, RocksDB field indexes, gossip membership, consistent hashing, and quorum replication.

---

## Table of Contents

- [Build Roadmap](#build-roadmap)
- [Features](#features)
- [Requirements](#requirements)
- [Building](#building)
- [Running the Server](#running-the-server)
- [Architecture Overview](#architecture-overview)
- [Wire Protocol](#wire-protocol)
- [Query Language Reference](#query-language-reference)
  - [DDL Operations](#ddl-operations)
  - [DML Operations](#dml-operations)
  - [Filter Operators](#filter-operators)
  - [Update Operators](#update-operators)
- [Java Client](#java-client)
- [Web UI](#web-ui)
- [Storage Backends](#storage-backends)
  - [Write Path — WAL + Index](#write-path--wal--index)
  - [Disk Layout](#disk-layout)
- [Distributed Cluster](#distributed-cluster)
  - [Cluster Topology](#cluster-topology)
  - [Consistent Hash Ring](#consistent-hash-ring)
  - [Write Path — Quorum Replication](#write-path--quorum-replication)
  - [Read Path — Quorum + Scatter-Gather](#read-path--quorum--scatter-gather)
  - [Failure Detection](#failure-detection)
  - [Hinted Handoff](#hinted-handoff)
- [Configuration Reference](#configuration-reference)
- [Testing](#testing)
- [Project Structure](#project-structure)
- [License](#license)

---

## Build Roadmap

JsonDB was built incrementally — each phase adds one fully working layer on top of the previous one. This is the plan followed:

```mermaid
timeline
    title JsonDB — Build Plan
    Phase 1 : Core Engine
            : In-memory document store
            : TCP wire protocol (binary framing)
            : DDL — createCollection / dropCollection
            : DML — insert / find / update / delete
            : Schema validation (strict + relaxed)
            : JSON query language (filter / sort / paginate)
    Phase 2 : Disk Storage Backend
            : One JSON file per document
            : Atomic rename for crash safety
            : StorageBackend interface (pluggable)
            : SQLite backend (alternate)
    Phase 2.5 : Write-Ahead Log
              : WAL append → commit → checkpoint cycle
              : Crash recovery (WalRecovery replay on startup)
              : LSN counter (replication cursor for Phase 4)
    Phase 2.6 : LSM-Tree Field Indexes
              : RocksDB per collection (one CF per field)
              : IndexedQueryPlanner — index scan vs full scan
              : TypedKeyEncoder for ordered range lookups
    Phase 2.7 : Embedded Web UI
              : Javalin HTTP server (same JVM)
              : REST API for all DDL + DML operations
              : React management console (query editor, metrics, cluster view)
    Phase 3 : Distributed Clustering
            : Consistent hash ring (MurmurHash3 + 150 vnodes)
            : Gossip-based membership (SWIM-style failure detection)
            : Request routing — local vs forward to owner
            : NodeForwarder (proxy writes to remote nodes)
    Phase 4 : Replication + Quorum
            : Replication factor N, write quorum W, read quorum R
            : ReplicationCoordinator (parallel writes to replicas)
            : Last-Write-Wins conflict resolution (_version + _updatedAt)
            : Hinted handoff (buffer writes for down nodes; replay on recovery)
    Phase 5 : Scatter-Gather Reads
            : Fan out find queries to all alive nodes
            : Merge + deduplicate results by document ID
            : LWW merge across replicas
```

---

## Features

- **Document store** — schema-optional JSON documents with automatic `_version` and `_updatedAt` metadata
- **Rich query language** — equality, comparison, set, regex, logical (`$and`/`$or`/`$not`), and array operators
- **Update operators** — `$set`, `$unset`, `$inc`, `$push`, `$pull`
- **Schema validation** — strict or relaxed mode; field types, required, and unique constraints
- **Pluggable storage** — disk-based (one JSON file per document) or SQLite backend
- **Write-Ahead Log (WAL)** — crash recovery; LSN cursor for replication
- **LSM-tree indexes** — RocksDB-backed field indexes for fast lookups
- **TCP interface** — length-prefixed binary framing with JSON payloads
- **HTTP / REST API** — Javalin-based REST endpoint and embedded Web UI
- **Distributed clustering** — gossip-based membership, consistent hashing, replication, hinted handoff
- **Masterless architecture** — no single point of failure; any node can serve reads and writes
- **Fat JAR packaging** — single executable JAR with all dependencies

---

## Requirements

- **Java 21** or later
- **Maven 3.8+**

---

## Building

```bash
# Compile and run tests
mvn clean verify

# Build the fat JAR (skipping tests)
mvn clean package -DskipTests
```

The fat JAR is produced at:

```
target/jsondb-1.0-SNAPSHOT-jar-with-dependencies.jar
```

---

## Running the Server

### Single Node

```bash
java -jar target/jsondb-1.0-SNAPSHOT-jar-with-dependencies.jar
```

This starts a server on **TCP port 5001** and **HTTP port 8080** with disk storage in `./data`.

### Command-Line Options

| Option | Default | Description |
|---|---|---|
| `--port <port>` | `5001` | TCP port for client connections |
| `--http-port <port>` | `8080` | HTTP port for REST API and Web UI |
| `--data-dir <path>` | `./data` | Data directory |
| `--threads <n>` | `32` | Thread pool size |
| `--storage disk\|sqlite` | `disk` | Storage backend |
| `--node-id <host:port>` | `localhost:<port>` | Node address for clustering |
| `--seeds <h:p,h:p,...>` | *(none)* | Comma-separated seed node addresses |
| `--gossip-ms <ms>` | `1000` | Gossip heartbeat interval |
| `--suspect-ms <ms>` | `5000` | Suspect threshold before marking a node suspect |
| `--dead-ms <ms>` | `15000` | Dead threshold before removing a node |

### Example: 3-Node Cluster

```bash
# Terminal 1 — first node (no seeds needed)
java -jar jsondb.jar --port 5001 --http-port 8081 --data-dir ./data1 --node-id localhost:5001

# Terminal 2 — seeds from node 1
java -jar jsondb.jar --port 5002 --http-port 8082 --data-dir ./data2 --node-id localhost:5002 --seeds localhost:5001

# Terminal 3 — seeds from both
java -jar jsondb.jar --port 5003 --http-port 8083 --data-dir ./data3 --node-id localhost:5003 --seeds localhost:5001,localhost:5002
```

---

## Architecture Overview

The system is organized into five vertical layers — each layer only talks to the one below it.

```mermaid
block-beta
  columns 3

  block:client_row:3
    TCP_CLIENT["TCP Client\n(JsonDbClient)"]
    HTTP_CLIENT["HTTP Client\n(Browser / curl)"]
    space
  end

  block:server_row:3
    TCP_SERVER["TcpServer\n:5001\n────────────\nConnectionHandler\nWireCodec"]
    HTTP_SERVER["HttpServer\n:8080\n────────────\nJavalin\nRestApiRouter"]
    space
  end

  block:routing_row:3
    REQUEST_ROUTER["RequestRouter\n────────────\nDDLHandler\nDMLHandler"]
    space
    space
  end

  block:dist_row:3
    GOSSIP["GossipMembership\n────────────\nheartbeat loop\nfailure detection"]
    RING["ConsistentHashRing\n────────────\nMurmurHash3\n150 vnodes"]
    REPLICATION["ReplicationCoordinator\n────────────\nquorum write/read\nhinted handoff"]
  end

  block:engine_row:3
    ENGINE["CollectionEngine\n────────────\nSchemaValidator\nQueryParser\nQueryExecutor\nPatchApplicator"]
    space
    space
  end

  block:storage_row:3
    DISK["DiskStorageBackend\n────────────\nWalManager\nIndexManager\nRocksDB"]
    SQLITE["SQLiteStorageBackend\n────────────\nConnectionPool\nSQLite WAL"]
    space
  end

  TCP_CLIENT --> TCP_SERVER
  HTTP_CLIENT --> HTTP_SERVER
  TCP_SERVER --> REQUEST_ROUTER
  HTTP_SERVER --> REQUEST_ROUTER
  REQUEST_ROUTER --> GOSSIP
  REQUEST_ROUTER --> RING
  REQUEST_ROUTER --> REPLICATION
  REPLICATION --> ENGINE
  REQUEST_ROUTER --> ENGINE
  ENGINE --> DISK
  ENGINE --> SQLITE
```

---

## Wire Protocol

Every message over TCP is a **length-prefixed binary frame**:

```mermaid
packet-beta
  0-15: "Magic (2 bytes) 0xDB 0x01"
  16-47: "Length (4 bytes, big-endian)"
  48-95: "Payload (N bytes, UTF-8 JSON)"
```

- **Magic bytes** `0xDB 0x01` — detect wrong-port connections and protocol version mismatch
- **Length** — unsigned 32-bit big-endian integer; max payload 64 MB
- **Payload** — UTF-8 encoded JSON document

### Request / Response Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant W as WireCodec
    participant R as RequestRouter
    participant D as DDL/DMLHandler
    participant E as CollectionEngine
    participant S as StorageBackend

    C->>+W: frame (magic + length + JSON)
    W->>+R: decode → Request
    R->>+D: dispatch by op
    D->>+E: execute
    E->>+S: read / write
    S-->>-E: result
    E-->>-D: InsertResult / docs / etc.
    D-->>-R: Response
    R-->>-W: encode
    W-->>-C: frame (magic + length + JSON)
```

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
  "requestId": "...",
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
| `COLLECTION_EXISTS` | `createCollection` with a name already in use |
| `INVALID_QUERY` | Malformed filter or query body |
| `STORAGE_ERROR` | Backend I/O failure |
| `NODE_UNAVAILABLE` | Forwarded node unreachable |
| `QUORUM_FAILURE` | Could not reach write/read quorum replicas |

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
- `strict: false` — schema defines a minimum contract; extra fields are allowed
- **Field types:** `string`, `integer`, `float`, `boolean`, `array`, `object`

#### dropCollection

```json
{
  "op": "dropCollection",
  "collection": "users",
  "body": {}
}
```

### Query Execution Pipeline

Every `find`, `update`, and `delete` passes through the same pipeline:

```mermaid
flowchart LR
    A["Client\nRequest"] --> B["QueryParser\nparse filter/sort/\nprojection/limit"]
    B --> C["QueryPlan"]
    C --> D{{"IndexedQueryPlanner\nindex available?"}}
    D -- yes --> E["RocksDB\nIndex Scan"]
    D -- no --> F["StorageBackend\nfindAll — full scan"]
    E --> G["QueryExecutor"]
    F --> G
    G --> H["Filter\napply FilterExpression"]
    H --> I["Sort\nComparator on field"]
    I --> J["Paginate\nskip + limit"]
    J --> K["Project\ninclude field list"]
    K --> L["Response\ndocuments + count"]
```

### Filter Expression Tree

Filters compose into a tree of `FilterExpression` objects:

```mermaid
classDiagram
    class FilterExpression {
        <<interface>>
        +test(Document) boolean
    }
    FilterExpression <|-- EqFilter
    FilterExpression <|-- ComparisonFilter
    FilterExpression <|-- InFilter
    FilterExpression <|-- ContainsFilter
    FilterExpression <|-- ExistsFilter
    FilterExpression <|-- RegexFilter
    FilterExpression <|-- AndFilter
    FilterExpression <|-- OrFilter
    FilterExpression <|-- NotFilter

    AndFilter --> FilterExpression : children
    OrFilter  --> FilterExpression : children
    NotFilter --> FilterExpression : inner
```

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

Response: `{ "insertedId": "u1" }`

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

- `filter` — omit to return all documents
- `projection.include` — list of fields to return; omit to return all fields
- `sort.direction` — `"asc"` or `"desc"`
- `limit` — `0` means no limit

Response: `{ "documents": [ {...}, {...} ], "count": 2 }`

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

Response: `{ "matchedCount": 1, "modifiedCount": 1 }`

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

Response: `{ "deletedCount": 1 }`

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

## Java Client

JsonDB ships with a built-in Java client (`jsondb.client.JsonDbClient`) that communicates over the TCP wire protocol:

```java
import jsondb.client.JsonDbClient;

try (JsonDbClient client = new JsonDbClient("localhost", 5001)) {
    // Create a collection
    client.send("""
        {
          "op": "createCollection",
          "collection": "users",
          "body": {
            "schema": {
              "fields": {
                "id":    { "type": "string",  "required": true, "unique": true },
                "email": { "type": "string",  "required": true, "unique": true },
                "age":   { "type": "integer", "required": false, "unique": false }
              },
              "strict": false
            }
          }
        }
        """);

    // Insert a document
    client.send("""
        {
          "op": "insert",
          "collection": "users",
          "body": {
            "document": { "id": "u1", "email": "alice@example.com", "age": 30 }
          }
        }
        """);

    // Query documents
    client.send("""
        {
          "op": "find",
          "collection": "users",
          "body": {
            "filter": { "age": { "$gte": 25 } },
            "sort":   { "field": "age", "direction": "asc" },
            "limit":  10
          }
        }
        """);
}
```

---

## Web UI

An embedded web UI is available at `http://localhost:8080` (or the configured `--http-port`).

```mermaid
graph LR
    Browser --> Javalin["Javalin HTTP Server\n:8080"]
    Javalin --> StaticFiles["Static Files\n/ui/* (classpath)"]
    Javalin --> API["/api/* routes"]
    API --> RestApiRouter
    RestApiRouter --> collections["/api/collections"]
    RestApiRouter --> query["/api/collections/{name}/query"]
    RestApiRouter --> docs["/api/collections/{name}/documents"]
    RestApiRouter --> metrics["/api/metrics"]
    RestApiRouter --> cluster["/api/cluster"]
    RestApiRouter --> genQuery["/api/generate-query"]
    RestApiRouter --> genDoc["/api/generate-document"]
```

Features:
- **Query editor** — write and run JSON queries directly in the browser
- **Collection browser** — view schemas, document counts, and metrics
- **WAL tail** — live view of recent WAL entries per collection
- **Metrics dashboard** — uptime, document count, WAL size
- **Cluster view** — node list with ALIVE / SUSPECT / DEAD status and lag

---

## Storage Backends

### Storage Backend Interface

```mermaid
classDiagram
    class StorageBackend {
        <<interface>>
        +open(name, config)
        +insert(doc) String
        +findById(id) Optional~Document~
        +findAll() List~Document~
        +update(id, node) boolean
        +delete(id) boolean
        +saveSchema(schema)
        +loadSchema() Optional~CollectionSchema~
        +checkpoint()
        +getMetrics() Map
        +getIndexManager() IndexManager
        +close()
        +drop()
    }
    StorageBackend <|.. DiskStorageBackend
    StorageBackend <|.. SQLiteStorageBackend
    DiskStorageBackend --> WalManager
    DiskStorageBackend --> IndexManager
    SQLiteStorageBackend --> ConnectionPool
```

### Write Path — WAL + Index

The disk backend uses a write-ahead log to guarantee crash safety. Every mutation follows this exact order:

```mermaid
sequenceDiagram
    participant CE as CollectionEngine
    participant DSB as DiskStorageBackend
    participant WAL as WalManager
    participant FS as Filesystem
    participant IDX as IndexManager

    CE->>DSB: insert(document)
    DSB->>WAL: append("INSERT", id, data) → LSN
    WAL->>FS: write intent line to wal.log (fdatasync)
    DSB->>FS: write <id>.json.tmp
    FS->>FS: atomic rename → <id>.json
    DSB->>WAL: commit(LSN)
    WAL->>FS: write commit line to wal.log (fdatasync)
    DSB->>IDX: IndexManager.onInsert(id, document)
    IDX->>IDX: RocksDB.put(field → id)
    DSB-->>CE: insertedId
```

### WAL Lifecycle

```mermaid
stateDiagram-v2
    [*] --> OPEN : WalManager.init\nload existing + replay

    state OPEN {
        [*] --> IDLE
        IDLE --> PENDING : append(op, id, data)\nassign LSN
        PENDING --> COMMITTED : commit(LSN)\nwrite commit record
        COMMITTED --> IDLE
    }

    OPEN --> CHECKPOINTING : checkpoint timer fires\nor WAL size > threshold
    CHECKPOINTING --> OPEN : atomic rewrite of wal.log\n(keep pending + post-checkpoint)\nwrite checkpoint file

    OPEN --> RECOVERY : crash / restart
    RECOVERY --> OPEN : WalRecovery.replay()\nre-apply committed entries\nrebuild indexes
```

### Disk Layout

```mermaid
graph TD
    DATA["data/"] --> COL1["users/"]
    DATA --> COL2["orders/"]
    COL1 --> SCHEMA["schema.json"]
    COL1 --> DOCS["documents/"]
    COL1 --> WALDIR["wal/"]
    COL1 --> IDXDIR["index/"]
    DOCS --> DOC1["u1.json"]
    DOCS --> DOC2["u2.json"]
    WALDIR --> WALLOG["wal.log"]
    WALDIR --> CHKPT["checkpoint"]
    IDXDIR --> ROCKSDB["RocksDB instance\n(one CF per indexed field)"]
```

### SQLite Backend

Use `--storage sqlite` to store all data in SQLite databases. Each collection maps to a table. Provides transactional guarantees through SQLite's built-in WAL mode.

```mermaid
graph LR
    SB["SQLiteStorageBackend"] --> CP["ConnectionPool\n(thread-local connections)"]
    CP --> DB[("users.db\nSQLite WAL mode")]
    DB --> T1["table: documents\n(id TEXT PRIMARY KEY,\n data TEXT JSON,\n created_at INTEGER)"]
    DB --> I1["CREATE INDEX ON\njson_extract(data, '$.email')"]
```

---

## Distributed Cluster

JsonDB implements a **masterless distributed architecture**: any node accepts reads and writes, routes to the correct owner, and replicates to peers.

```mermaid
graph TB
    subgraph Clients
        C1["Client A"]
        C2["Client B"]
    end

    subgraph Cluster["JsonDB Cluster"]
        N1["Node 1\nlocalhost:5001"]
        N2["Node 2\nlocalhost:5002"]
        N3["Node 3\nlocalhost:5003"]

        N1 <-->|gossip heartbeat| N2
        N2 <-->|gossip heartbeat| N3
        N3 <-->|gossip heartbeat| N1

        N1 -->|"forward if not owner"| N2
        N1 -->|"forward if not owner"| N3
    end

    C1 --> N1
    C2 --> N3
```

### Consistent Hash Ring

```mermaid
graph TD
    KEY["partition key\n(collection name or doc id)"] --> HASH["MurmurHash3\n128-bit → lower 64 bits"]
    HASH --> RING{{"TreeMap ring\n(sorted by hash)"}}
    RING --> CEIL["ceilingEntry(hash)\n→ primary node\n(wrap around if null)"]
    CEIL --> REPLICAS["walk ring for N\ndistinct physical nodes\n→ replica set"]

    subgraph "Ring Topology (150 vnodes per node)"
        V1["vnode-1 → Node A"]
        V2["vnode-2 → Node B"]
        V3["vnode-3 → Node A"]
        V4["vnode-4 → Node C"]
        V5["vnode-5 → Node B"]
        V1 --> V2 --> V3 --> V4 --> V5
    end
```

### Cluster Topology

```mermaid
graph LR
    subgraph "Node lifecycle (Main.java)"
        START["JVM starts"] --> LOAD["loadExisting()\nrestore collections"]
        LOAD --> RING_INIT["ConsistentHashRing.addNode(self)"]
        RING_INIT --> GOSSIP_INIT["GossipMembership.init(self)"]
        GOSSIP_INIT --> BOOTSTRAP["bootstrap(seeds)\nsend initial gossipSync"]
        BOOTSTRAP --> RUNNING["start TCP + HTTP\nstart gossip loops"]
        RUNNING --> SHUTDOWN["shutdown hook\nclose DB + stop gossip"]
    end
```

### Write Path — Quorum Replication

```mermaid
sequenceDiagram
    participant C as Client
    participant Coord as Any Node (Coordinator)
    participant Ring as ConsistentHashRing
    participant RC as ReplicationCoordinator
    participant R1 as Replica 1 (owner)
    participant R2 as Replica 2
    participant R3 as Replica 3
    participant HS as HintedHandoffStore

    C->>Coord: insert / update / delete
    Coord->>Ring: getReplicas(collection, RF=3)
    Ring-->>Coord: [R1, R2, R3]
    Coord->>RC: handleReplicatedWrite(request, replicas)
    RC->>RC: prepareForReplication\n(set _version, _updatedAt)

    par fan-out to all replicas
        RC->>R1: forward write (self → local DMLHandler)
        RC->>R2: forward write (TCP)
        RC->>R3: forward write (TCP)
    end

    R1-->>RC: ACK ✓
    R2-->>RC: ACK ✓
    Note over RC: writeQuorum=2 satisfied → return success
    RC-->>Coord: Response OK
    Coord-->>C: Response OK

    R3--xRC: timeout (node down)
    RC->>HS: storeHint(R3, request)
    Note over HS: persisted to disk for later delivery
```

### Read Path — Quorum + Scatter-Gather

```mermaid
flowchart TD
    REQ["find request"] --> HAS_ID{{"has document ID?"}}

    HAS_ID -- yes --> QUORUM["Quorum Read\ngetReplicas(id, RF=3)\nask readQuorum=2 replicas"]
    QUORUM --> MERGE_Q["LWW merge\n(highest _version wins;\ntie-break by _updatedAt)"]
    MERGE_Q --> RESP1["Response"]

    HAS_ID -- no --> SCATTER["Scatter-Gather\nfan out to all alive nodes\n(parallel CompletableFutures)"]
    SCATTER --> WAIT["collect responses\n(5s timeout)"]
    WAIT --> DEDUP["deduplicate by doc id\nLWW merge across replicas"]
    DEDUP --> RESP2["Response"]
```

### Failure Detection

```mermaid
stateDiagram-v2
    [*] --> ALIVE : node joins cluster\nor first gossip received

    ALIVE --> ALIVE : gossip heartbeat received\n(version advances)
    ALIVE --> SUSPECT : silent for suspectThresholdMs\n(default 5s)

    SUSPECT --> ALIVE : heartbeat resumes\n(generation ≥ current)
    SUSPECT --> DEAD : silent for deadThresholdMs\n(default 15s)

    DEAD --> ALIVE : node restarts\n(higher generation seen)\nring.addNode / hint delivery
    DEAD --> [*] : ring.removeNode(node)
```

| State | Description |
|---|---|
| **ALIVE** | Node is responding to gossip heartbeats |
| **SUSPECT** | No heartbeat received within `--suspect-ms` |
| **DEAD** | No heartbeat received within `--dead-ms`; removed from hash ring |

### Gossip Protocol

```mermaid
sequenceDiagram
    participant A as Node A (self)
    participant B as Node B
    participant C as Node C

    loop every gossipIntervalMs (1s)
        A->>A: increment own version
        A->>A: pick K=3 random non-DEAD peers
        par gossip fan-out
            A->>B: gossipSync { member table }
            A->>C: gossipSync { member table }
        end
        B-->>A: ack
        C-->>A: ack
        B->>B: merge member table\n(higher gen/ver wins)
        C->>C: merge member table
    end

    loop every gossipIntervalMs (failure detection)
        A->>A: for each peer:\n  elapsed = now - lastSeen\n  if elapsed > suspectMs → SUSPECT\n  if elapsed > deadMs → DEAD
    end
```

### Hinted Handoff

```mermaid
sequenceDiagram
    participant W as Write coordinator
    participant HS as HintedHandoffStore
    participant DOWN as Down Node (R3)
    participant GOSSIP as GossipMembership

    W->>DOWN: forward write
    DOWN--xW: connection refused
    W->>HS: storeHint(R3, request)\n(serialized to hints/<nodeId>/*.json)

    Note over DOWN: node recovers and restarts

    DOWN->>GOSSIP: send gossipSync with new generation
    GOSSIP->>GOSSIP: merge → status DEAD→ALIVE
    GOSSIP->>W: onNodeAlive(R3) event
    W->>HS: drainHints(R3)
    HS-->>W: [hint1, hint2, ...]

    loop for each hint
        W->>DOWN: forward stored write
        DOWN-->>W: ACK ✓
    end
```

---

## Configuration Reference

All settings are provided as command-line arguments. Default values cover most single-node use cases.

| Flag | Default | Description |
|---|---|---|
| `--port` | `5001` | TCP port for client and inter-node connections |
| `--http-port` | `8080` | Port for REST API and Web UI |
| `--storage` | `disk` | Storage backend: `disk` or `sqlite` |
| `--data-dir` | `./data` | Root directory for all data |
| `--threads` | `32` | Max concurrent TCP connections |
| `--node-id` | `localhost:<port>` | Cluster node identity |
| `--seeds` | *(none)* | Comma-separated seed nodes for bootstrap |
| `--gossip-ms` | `1000` | Milliseconds between gossip rounds |
| `--suspect-ms` | `5000` | Silence duration before SUSPECT |
| `--dead-ms` | `15000` | Silence duration before DEAD + ring removal |

**Replication settings** (code defaults — configurable via `ReplicationCoordinator` constructor):

| Setting | Default | Description |
|---|---|---|
| `replicationFactor` | `3` | Number of replicas per document/collection |
| `writeQuorum` | `2` | Minimum ACKs required for write success |
| `readQuorum` | `2` | Replicas consulted on quorum read |
| `virtualNodes` | `150` | Virtual nodes per physical node in the ring |

---

## Testing

```bash
# Run all tests
mvn test

# Run a specific test class
mvn test -Dtest=IntegrationTest

# Run all tests with verbose output
mvn test -X
```

Available test suites:

| Test Class | Description |
|---|---|
| `IntegrationTest` | End-to-end tests for single-node operations |
| `SQLiteIntegrationTest` | Integration tests for the SQLite backend |
| `IndexTest` | Tests for RocksDB-backed field indexes |
| `WalRecoveryTest` | WAL crash recovery — simulate crash, verify replay |
| `ClusterTest` | Multi-node cluster and gossip tests |
| `ReplicationTest` | Replication and quorum write/read tests |

---

## Project Structure

```
src/main/java/jsondb/
├── client/
│   └── JsonDbClient.java              TCP client library
├── core/
│   ├── engine/
│   │   ├── CollectionEngine.java       Core collection operations
│   │   ├── CollectionIndex.java        In-memory unique field index
│   │   ├── InsertResult.java
│   │   ├── UpdateResult.java
│   │   └── DeleteResult.java
│   ├── model/
│   │   ├── Document.java               JSON document wrapper
│   │   ├── CollectionSchema.java       Schema definition
│   │   ├── FieldDefinition.java        Field type / required / unique
│   │   └── FieldType.java              Supported field types
│   ├── query/
│   │   ├── QueryParser.java            Parse JSON filter → QueryPlan
│   │   ├── QueryPlan.java              Filter + sort + projection + pagination
│   │   ├── QueryExecutor.java          Execute plan against storage
│   │   ├── IndexedQueryPlanner.java    Optimize queries via indexes
│   │   ├── FilterExpression.java       Filter predicate interface
│   │   ├── ProjectionSpec.java         Field projection
│   │   ├── SortSpec.java               Sort specification
│   │   ├── filter/                     $eq $ne $gt $gte $lt $lte $in $nin
│   │   │                               $contains $exists $regex $and $or $not
│   │   ├── update/
│   │   │   └── PatchApplicator.java    Apply $set/$unset/$inc/$push/$pull
│   │   └── generator/
│   │       ├── QueryGenerator.java     AI-assisted query generation
│   │       └── DocumentGenerator.java  AI-assisted document generation
│   └── schema/
│       ├── SchemaRegistry.java         Schema storage and lookup
│       ├── SchemaValidator.java        Validate docs against schema
│       └── ValidationResult.java
├── distributed/
│   ├── handler/
│   │   └── GossipHandler.java          Handle incoming gossip frames
│   ├── membership/
│   │   ├── GossipMembership.java       Gossip protocol + SWIM failure detection
│   │   ├── GossipMessage.java          Gossip wire message
│   │   ├── NodeAddress.java            host:port address
│   │   └── NodeState.java              ALIVE / SUSPECT / DEAD + generation/version
│   ├── partition/
│   │   ├── PartitionRouter.java        Route request to primary / replica set
│   │   ├── NodeForwarder.java          Forward requests to remote nodes over TCP
│   │   └── HintedHandoffStore.java     Buffer + replay missed writes
│   ├── replication/
│   │   └── ReplicationCoordinator.java Quorum write/read + scatter-gather
│   └── ring/
│       └── ConsistentHashRing.java     MurmurHash3 ring with 150 vnodes
├── protocol/
│   ├── codec/
│   │   ├── Request.java                Decoded request object
│   │   ├── RequestDecoder.java         JSON → Request
│   │   └── Response.java               Response + error envelope
│   └── wire/
│       └── WireCodec.java              Binary frame read/write (magic + length + payload)
├── server/
│   ├── Main.java                       Entry point + startup wiring
│   ├── TcpServer.java                  TCP listener + thread pool
│   ├── HttpServer.java                 Javalin HTTP server + SPA fallback
│   ├── ConnectionHandler.java          Per-connection request loop
│   ├── RequestRouter.java              Dispatch to DDL/DML or distributed layer
│   ├── RestApiRouter.java              REST API route definitions
│   ├── Database.java                   Collection lifecycle + checkpoint scheduler
│   ├── DDLHandler.java                 createCollection / dropCollection
│   └── DMLHandler.java                 insert / find / update / delete
└── storage/
    ├── api/
    │   ├── StorageBackend.java         Storage interface
    │   ├── StorageConfig.java          Backend configuration (path, WAL settings)
    │   ├── StorageFactory.java         Backend factory
    │   ├── StorageException.java
    │   └── DuplicateKeyException.java
    ├── disk/
    │   └── DiskStorageBackend.java     File-per-document + WAL + RocksDB indexes
    ├── sqlite/
    │   ├── SQLiteStorageBackend.java   SQLite-based storage (one table per collection)
    │   └── ConnectionPool.java         Thread-local SQLite connection pool
    ├── index/
    │   ├── IndexManager.java           Manage per-collection field indexes
    │   ├── FieldIndex.java             Index interface
    │   ├── RocksDbFieldIndex.java      RocksDB LSM-tree index
    │   └── TypedKeyEncoder.java        Encode typed keys for ordered range lookups
    └── wal/
        ├── WalManager.java             Write-ahead log (append/commit/checkpoint)
        ├── WalEntry.java               WAL log entry (LSN, op, id, data, committed)
        └── WalRecovery.java            Replay WAL on startup after crash
```

---

## License

This project is provided as-is for educational and experimental purposes.
