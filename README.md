# JsonDB

A document-oriented JSON database built in Java with TCP and HTTP interfaces, pluggable storage backends, and a masterless distributed architecture.

---

## Table of Contents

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
- [Distributed Cluster](#distributed-cluster)
- [Configuration Reference](#configuration-reference)
- [Testing](#testing)
- [Project Structure](#project-structure)
- [License](#license)

---

## Features

- **Document store** — schema-optional JSON documents with automatic `_version` and `_updatedAt` metadata
- **Rich query language** — equality, comparison, set, regex, logical (`$and`/`$or`/`$not`), and array operators
- **Update operators** — `$set`, `$unset`, `$inc`, `$push`, `$pull`
- **Schema validation** — strict or relaxed mode; field types, required, and unique constraints
- **Pluggable storage** — disk-based (one JSON file per document) or SQLite backend
- **Write-Ahead Log (WAL)** — crash recovery for the disk backend
- **LSM-tree indexes** — RocksDB-backed field indexes for fast lookups on indexed fields
- **TCP interface** — length-prefixed binary framing with JSON payloads
- **HTTP / REST API** — Javalin-based REST endpoint and embedded Web UI
- **Distributed clustering** — gossip-based membership, consistent hashing, replication, and hinted handoff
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
# Terminal 1
java -jar jsondb.jar --port 5001 --http-port 8081 --data-dir ./data1 --node-id localhost:5001

# Terminal 2
java -jar jsondb.jar --port 5002 --http-port 8082 --data-dir ./data2 --node-id localhost:5002 --seeds localhost:5001

# Terminal 3
java -jar jsondb.jar --port 5003 --http-port 8083 --data-dir ./data3 --node-id localhost:5003 --seeds localhost:5001,localhost:5002
```

---

## Architecture Overview

```mermaid
graph TD
    subgraph TCP_SERVER_LAYER["TCP Server Layer"]
        TcpServer --> ConnectionHandler
        ConnectionHandler --> WireCodec["WireCodec\n(frame read/write)"]
        WireCodec --> RequestRouter
        RequestRouter --> DDLHandler
        RequestRouter --> DMLHandler
    end

    subgraph HTTP_LAYER["HTTP Layer"]
        HttpServer --> RestApiRouter
        HttpServer --> WebUI["Web UI"]
    end

    subgraph DISTRIBUTED_LAYER["Distributed Layer"]
        PartitionRouter --> ConsistentHashRing
        GossipMembership["GossipMembership\n(failure detection)"] --> ConsistentHashRing
        PartitionRouter --> ReplicationCoordinator["ReplicationCoordinator\n(quorum write/read)"]
        ReplicationCoordinator --> HintedHandoffStore["HintedHandoffStore\n(missed-write buffer)"]
        ReplicationCoordinator --> NodeForwarder["NodeForwarder\n(proxy to remote node)"]
    end

    subgraph CORE_ENGINE["Core Engine"]
        CollectionEngine --> SchemaRegistry
        CollectionEngine --> SchemaValidator
        CollectionEngine --> QueryParser
        QueryParser --> QueryPlan
        CollectionEngine --> QueryExecutor["QueryExecutor\n(filter, sort, project, paginate)"]
    end

    subgraph STORAGE_LAYER["Storage Layer"]
        StorageBackend{{"StorageBackend\n(interface)"}}
        StorageBackend --> DiskStorageBackend["DiskStorageBackend\n(one JSON file per doc)"]
        StorageBackend --> SQLiteStorageBackend["SQLiteStorageBackend\n(one table per collection)"]
        IndexManager --> RocksDbFieldIndex["RocksDbFieldIndex\n(LSM-tree indexes)"]
        WalManager --> WalRecovery["WalRecovery\n(crash recovery)"]
    end

    TCP_SERVER_LAYER --> DISTRIBUTED_LAYER
    HTTP_LAYER --> CORE_ENGINE
    DISTRIBUTED_LAYER --> CORE_ENGINE
    CORE_ENGINE --> STORAGE_LAYER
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
    participant H as DDL/DML Handler
    participant E as CollectionEngine

    C->>W: Send frame (magic + length + JSON)
    W->>R: Decode → Request
    R->>H: Dispatch by op
    H->>E: Execute operation
    E-->>H: Result
    H-->>R: Response
    R-->>W: Encode → Response
    W-->>C: Send frame (magic + length + JSON)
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

```mermaid
graph LR
    A["Client Request"] --> B["QueryParser"]
    B --> C["QueryPlan\n(filter + sort + pagination)"]
    C --> D{"IndexedQueryPlanner"}
    D -->|index available| E["Index Lookup\n(RocksDB)"]
    D -->|no index| F["Full Scan\n(StorageBackend.findAll)"]
    E --> G["QueryExecutor"]
    F --> G
    G --> H["Filter"]
    H --> I["Sort"]
    I --> J["Paginate\n(skip + limit)"]
    J --> K["Project\n(field selection)"]
    K --> L["Response"]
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
    String createResp = client.send("""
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
    String insertResp = client.send("""
        {
          "op": "insert",
          "collection": "users",
          "body": {
            "document": { "id": "u1", "email": "alice@example.com", "age": 30 }
          }
        }
        """);

    // Query documents
    String findResp = client.send("""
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

An embedded web UI is available at `http://localhost:8080` (or the configured `--http-port`). It provides a browser-based interface for browsing collections and executing queries.

---

## Storage Backends

```mermaid
graph LR
    subgraph Disk Backend
        DiskStorage["DiskStorageBackend"] --> DocFiles["documents/<id>.json"]
        DiskStorage --> SchemaFile["schema.json"]
        WAL["WalManager"] --> WalLog["WAL log file"]
        WAL --> WalRecovery["WalRecovery\n(replay on startup)"]
        Idx["IndexManager"] --> RocksDB["RocksDbFieldIndex\n(LSM-tree)"]
    end

    subgraph SQLite Backend
        SQLiteStorage["SQLiteStorageBackend"] --> DB[("SQLite .db file")]
        ConnPool["ConnectionPool"] --> DB
    end
```

### Disk Backend (default)

Each collection is stored as a directory under the data directory:

```
data/
  users/
    schema.json
    documents/
      <id>.json
      <id>.json
  orders/
    schema.json
    documents/
      ...
```

- **Writes** use atomic rename (`<id>.json.tmp` → `<id>.json`) for crash safety
- **WAL** (Write-Ahead Log) provides crash recovery — replays uncommitted operations on startup
- **Indexes** — RocksDB-backed LSM-tree field indexes for fast lookups on `unique` fields

### SQLite Backend

Use `--storage sqlite` to store all data in SQLite databases. Each collection maps to a table. Provides transactional guarantees through SQLite's built-in WAL mode.

---

## Distributed Cluster

JsonDB implements a **masterless distributed architecture** using:

- **Gossip-based membership** — nodes discover each other and detect failures via periodic heartbeats
- **Consistent hash ring** — documents are partitioned across nodes using consistent hashing with virtual nodes
- **Replication** — configurable replication factor with quorum-based reads and writes
- **Hinted handoff** — when a replica node is temporarily unavailable, writes are buffered and delivered when the node recovers

### Cluster Topology

```mermaid
graph TD
    Client(["Client"]) --> N1 & N2 & N3

    subgraph Cluster
        N1["Node 1\n(localhost:5001)"]
        N2["Node 2\n(localhost:5002)"]
        N3["Node 3\n(localhost:5003)"]
        N1 <-->|gossip| N2
        N2 <-->|gossip| N3
        N3 <-->|gossip| N1
    end

    N1 --> Ring(["Consistent Hash Ring\n(virtual nodes)"])
    N2 --> Ring
    N3 --> Ring
```

### Write Path (Quorum Replication)

```mermaid
sequenceDiagram
    participant C as Client
    participant Coord as Coordinator Node
    participant R1 as Replica 1
    participant R2 as Replica 2
    participant R3 as Replica 3

    C->>Coord: Write request
    Coord->>Coord: Hash document ID → ring lookup
    par Replicate to all replicas
        Coord->>R1: Forward write
        Coord->>R2: Forward write
        Coord->>R3: Forward write
    end
    R1-->>Coord: ACK
    R2-->>Coord: ACK
    Note over Coord: writeQuorum=2 reached
    Coord-->>C: Success
    R3--xCoord: Timeout (node down)
    Note over Coord: Store hint for R3
```

### Failure Detection

```mermaid
stateDiagram-v2
    [*] --> ALIVE : Node joins / heartbeat received
    ALIVE --> SUSPECT : No heartbeat for suspectThresholdMs
    SUSPECT --> ALIVE : Heartbeat received
    SUSPECT --> DEAD : No heartbeat for deadThresholdMs
    DEAD --> ALIVE : Node rejoins & heartbeat received
    DEAD --> [*] : Removed from ring
```

| State | Description |
|---|---|
| **ALIVE** | Node is responding to gossip |
| **SUSPECT** | No heartbeat received within `--suspect-ms` |
| **DEAD** | No heartbeat received within `--dead-ms`; removed from hash ring |

---

## Configuration Reference

All settings can be provided as command-line arguments. For cluster deployments, a `node.json` configuration file can be used:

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
    "seeds":              ["node-2:5002", "node-3:5002"],
    "replicationFactor":  3,
    "writeQuorum":        2,
    "readQuorum":         2,
    "gossipIntervalMs":   1000,
    "suspectThresholdMs": 5000,
    "deadThresholdMs":    15000,
    "virtualNodes":       150
  }
}
```

| Field | Default | Description |
|---|---|---|
| `nodeId` | *required* | Unique identifier for this node |
| `tcpPort` | `5001` | Port for client and inter-node TCP connections |
| `gossipPort` | `5002` | Port for gossip heartbeat messages |
| `storage` | `"disk"` | Storage backend: `"disk"` or `"sqlite"` |
| `dataDir` | *required* | Root directory for data |
| `threadPoolSize` | `32` | Max concurrent connections |
| `replicationFactor` | `3` | Number of replicas per document |
| `writeQuorum` | `2` | Minimum replica ACKs required for write success |
| `readQuorum` | `2` | Number of replicas consulted on read |
| `virtualNodes` | `150` | Virtual nodes per physical node in the hash ring |
| `gossipIntervalMs` | `1000` | Milliseconds between gossip rounds |
| `suspectThresholdMs` | `5000` | Milliseconds before marking a node SUSPECT |
| `deadThresholdMs` | `15000` | Milliseconds before marking a node DEAD |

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
| `WalRecoveryTest` | WAL crash recovery tests |
| `ClusterTest` | Multi-node cluster and gossip tests |
| `ReplicationTest` | Replication and quorum tests |

---

## Project Structure

```
jsondb/
├── client/
│   └── JsonDbClient.java              TCP client library
├── core/
│   ├── engine/
│   │   ├── CollectionEngine.java       Core collection operations
│   │   ├── CollectionIndex.java        Index management per collection
│   │   ├── InsertResult.java
│   │   ├── UpdateResult.java
│   │   └── DeleteResult.java
│   ├── model/
│   │   ├── Document.java               JSON document wrapper
│   │   ├── CollectionSchema.java       Schema definition
│   │   ├── FieldDefinition.java        Field type/required/unique
│   │   └── FieldType.java              Supported field types
│   ├── query/
│   │   ├── QueryParser.java            Parse JSON filter to plan
│   │   ├── QueryPlan.java              Filter + sort + pagination
│   │   ├── QueryExecutor.java          Execute plan against storage
│   │   ├── IndexedQueryPlanner.java    Optimize queries using indexes
│   │   ├── FilterExpression.java       Filter interface
│   │   ├── ProjectionSpec.java         Field projection
│   │   ├── SortSpec.java               Sort specification
│   │   ├── filter/                     Filter implementations
│   │   └── update/
│   │       └── PatchApplicator.java    Apply $set/$unset/$inc/$push/$pull
│   └── schema/
│       ├── SchemaRegistry.java         Schema storage and lookup
│       ├── SchemaValidator.java        Validate docs against schema
│       └── ValidationResult.java
├── distributed/
│   ├── handler/
│   │   └── GossipHandler.java          Handle incoming gossip messages
│   ├── membership/
│   │   ├── GossipMembership.java       Gossip protocol implementation
│   │   ├── GossipMessage.java          Gossip message format
│   │   ├── NodeAddress.java            Node host:port address
│   │   └── NodeState.java              ALIVE / SUSPECT / DEAD
│   ├── partition/
│   │   ├── PartitionRouter.java        Route requests to correct node
│   │   ├── NodeForwarder.java          Forward requests over TCP
│   │   └── HintedHandoffStore.java     Buffer writes for down nodes
│   ├── replication/
│   │   └── ReplicationCoordinator.java Quorum-based replication
│   └── ring/
│       └── ConsistentHashRing.java     Consistent hash ring with vnodes
├── protocol/
│   ├── codec/
│   │   ├── Request.java                Decoded request object
│   │   ├── RequestDecoder.java         JSON → Request
│   │   └── Response.java               Response object
│   └── wire/
│       └── WireCodec.java              Binary frame read/write
├── server/
│   ├── Main.java                       Entry point
│   ├── TcpServer.java                  TCP listener
│   ├── HttpServer.java                 HTTP/REST server (Javalin)
│   ├── ConnectionHandler.java          Per-connection loop
│   ├── RequestRouter.java              Route to DDL/DML handlers
│   ├── RestApiRouter.java              REST API routes
│   ├── Database.java                   Collection manager
│   ├── DDLHandler.java                 create/drop collection
│   └── DMLHandler.java                 insert/find/update/delete
└── storage/
    ├── api/
    │   ├── StorageBackend.java         Storage interface
    │   ├── StorageConfig.java          Backend configuration
    │   ├── StorageFactory.java         Backend factory interface
    │   ├── StorageException.java
    │   └── DuplicateKeyException.java
    ├── disk/
    │   └── DiskStorageBackend.java     File-per-document storage
    ├── sqlite/
    │   ├── SQLiteStorageBackend.java   SQLite-based storage
    │   └── ConnectionPool.java         SQLite connection pooling
    ├── index/
    │   ├── IndexManager.java           Manage field indexes
    │   ├── FieldIndex.java             Index interface
    │   ├── RocksDbFieldIndex.java      RocksDB LSM-tree index
    │   └── TypedKeyEncoder.java        Encode typed keys for ordering
    └── wal/
        ├── WalManager.java             Write-ahead log
        ├── WalEntry.java               WAL log entry
        └── WalRecovery.java            Replay WAL on startup
```

---

## License

This project is provided as-is for educational and experimental purposes.
