# How the Distributed Layer Works

This document is a deep-dive into every moving part of JsonDB's distributed system — how nodes find each other, how data is placed and replicated, how failures are detected and recovered from, and how reads and writes achieve quorum.

---

## Table of Contents

1. [Design Principles](#1-design-principles)
2. [The Consistent Hash Ring](#2-the-consistent-hash-ring)
3. [Gossip Membership & Failure Detection](#3-gossip-membership--failure-detection)
4. [Request Routing](#4-request-routing)
5. [Replication — Quorum Writes](#5-replication--quorum-writes)
6. [Replication — Quorum Reads](#6-replication--quorum-reads)
7. [Scatter-Gather Reads](#7-scatter-gather-reads)
8. [Hinted Handoff](#8-hinted-handoff)
9. [DDL Broadcasting](#9-ddl-broadcasting)
10. [Conflict Resolution — Last Write Wins](#10-conflict-resolution--last-write-wins)
11. [Node Lifecycle](#11-node-lifecycle)
12. [Data Flow End-to-End](#12-data-flow-end-to-end)
13. [Key Classes Quick Reference](#13-key-classes-quick-reference)

---

## 1. Design Principles

JsonDB's distributed layer is built on four ideas:

| Principle | What it means here |
|---|---|
| **Masterless** | Any node accepts any request. There is no primary or leader. |
| **Eventual consistency** | Writes are accepted as soon as `W` replicas ACK. The remaining replicas catch up asynchronously. |
| **Partition tolerance** | Writes that can't reach all replicas are buffered (hinted handoff) and delivered when the target recovers. |
| **Symmetric peers** | Every node runs the same code. There are no coordinator-only or replica-only roles. |

The tradeoffs are deliberately MongoDB/Cassandra-style: favour availability and write throughput over strict consistency. A quorum of `W=2` out of `N=3` means the system tolerates one node being down without blocking writes.

---

## 2. The Consistent Hash Ring

**File:** `distributed/ring/ConsistentHashRing.java`

### What it does

The ring decides which node **owns** a given collection or document. The ownership answer must be deterministic — every node in the cluster must arrive at the same answer independently, using only the ring's current state and a hash function.

### Virtual nodes

Each physical node is represented by **150 virtual nodes** on the ring. A virtual node is just a hash-space slot: `hash("localhost:5001#0")`, `hash("localhost:5001#1")`, ..., `hash("localhost:5001#149")`.

```mermaid
graph LR
    subgraph "Hash ring (360° circle, values 0 → Long.MAX_VALUE)"
        direction LR
        V1["vn A#0"] --> V2["vn B#0"] --> V3["vn A#1"] --> V4["vn C#0"] --> V5["vn B#1"] --> V6["vn C#1"] --> V7["..."]
    end
```

Without virtual nodes a ring with 3 nodes would have 3 slots and any node addition/removal would shift roughly 1/3 of all keys. With 150 vnodes per node the load spreads more evenly and a node removal shifts only ~1/150 of keys per vnode.

### Hash function

The ring uses **MurmurHash3 (128-bit, x64 variant)** implemented from scratch — the lower 64 bits of the hash are used as the ring position. MurmurHash3 has excellent distribution and is fast; it is not cryptographic.

```java
// ConsistentHashRing.java — partition key → ring position
long key = hash(partitionKey);                 // MurmurHash3
Map.Entry<Long, NodeAddress> e = ring.ceilingEntry(key);
return (e != null) ? e.getValue() : ring.firstEntry().getValue(); // wrap-around
```

### Partition key strategy

| Situation | Partition key used |
|---|---|
| Collection-level routing | `collection` name |
| Document-level routing | `collection + ":" + docId` |

Phase 3 originally used collection-level routing only (entire collection → one node). Phase 5 introduced document-level routing so a single large collection distributes documents across the cluster.

### Getting replicas

For replication the ring walks forward from the primary slot and collects up to `N` **distinct physical nodes**:

```java
// ConsistentHashRing.java — walk ring to find N distinct physical nodes
for (NodeAddress addr : ring.tailMap(key).values()) {
    if (seen.add(addr.id())) result.add(addr);   // add only if not already seen
    if (result.size() == replicationFactor) return result;
}
// wrap around if we hit the end
for (NodeAddress addr : ring.values()) { ... }
```

This means replica placement is **topology-aware by default** — as long as vnodes from different physical nodes interleave, the replicas will be spread across distinct machines.

```mermaid
graph TD
    subgraph "3-node ring — replica placement for key K"
        K["hash(K)"] -->|ceiling| P["Primary = Node A"]
        P -->|next distinct| R1["Replica 1 = Node B"]
        R1 -->|next distinct| R2["Replica 2 = Node C"]
    end
```

---

## 3. Gossip Membership & Failure Detection

**File:** `distributed/membership/GossipMembership.java`

### The member table

Every node maintains a `ConcurrentHashMap<String, NodeState>` called the **member table** — a snapshot of the entire cluster's known state:

```
member table:
  "localhost:5001" → ALIVE  (gen=1, v=4821)
  "localhost:5002" → ALIVE  (gen=1, v=4819)
  "localhost:5003" → SUSPECT (gen=1, v=3100)
```

Each entry has three fields:

| Field | Type | Meaning |
|---|---|---|
| `status` | `ALIVE / SUSPECT / DEAD` | Current health assessment |
| `generation` | `long` | Incremented on each node restart — used to distinguish a rebooted node from a stale one |
| `version` | `long` | Incremented on every heartbeat tick — used to detect liveness |

### Heartbeat loop

Every `gossipIntervalMs` (default 1 s) each node:

1. Increments its own `version` counter
2. Picks **K = 3** random non-DEAD peers
3. Sends each a `gossipSync` TCP frame containing its full member table

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B
    participant C as Node C

    loop every 1s
        A->>A: ownVersion++
        A->>A: pick 3 random peers
        A->>B: gossipSync { member table }
        A->>C: gossipSync { member table }
        B-->>A: ack + B's member table
        C-->>A: ack + C's member table
        B->>B: merge(A's table)
        C->>C: merge(A's table)
    end
```

The response from each peer also contains **their** member table. This means every gossip round is a bidirectional exchange: both sides learn from each other in a single round-trip.

### Merge rules

When a `gossipSync` arrives, `GossipMembership.merge()` applies these rules per entry:

```
incoming (id, gen, ver, status):
  IF id is unknown          → add as ALIVE, update lastSeen
  IF incoming.gen > current.gen → node restarted: reset to ALIVE, update lastSeen
  IF incoming.gen == current.gen AND incoming.ver > current.ver
                            → newer heartbeat: update ver/status, update lastSeen
  ELSE                      → stale, ignore
```

**Why generation?** If a node crashes and restarts quickly, its `version` might be lower than the last known value (it reset to 0). The `generation` field is persisted across restarts (conceptually — currently seeded at startup time, Phase 6 would persist it to disk) and is incremented on each start. A higher generation always wins, regardless of version.

### Failure detection loop

A second scheduler also fires every `gossipIntervalMs` and checks wall-clock time since last version advance:

```
elapsed = now - lastSeen[node]

if elapsed > deadThresholdMs (15s)    → mark DEAD  → ring.removeNode(), fire onNodeDead
if elapsed > suspectThresholdMs (5s)  → mark SUSPECT → fire onNodeSuspect
```

```mermaid
stateDiagram-v2
    [*] --> ALIVE : first gossip received / node joins

    ALIVE --> ALIVE : gossipSync received\nversion advances\nlastSeen updated

    ALIVE --> SUSPECT : no version advance\nfor > 5s (suspectThresholdMs)

    SUSPECT --> ALIVE : gossipSync received again\n(version or generation advances)

    SUSPECT --> DEAD : still silent\nfor > 15s (deadThresholdMs)

    DEAD --> ALIVE : node restarts with\nhigher generation\nring.addNode() called\nhints delivered

    DEAD --> [*] : ring.removeNode()
```

### Why gossip scales

With N nodes and fan-out K=3, information about a new node or a failure propagates in `O(log N)` rounds. At 1 s per round a 100-node cluster converges in ~7 s. Gossip has no single point of failure — any node can start the spread.

---

## 4. Request Routing

**File:** `server/RequestRouter.java`

`RequestRouter.dispatch()` is called for every incoming TCP frame. It decides whether to handle the request locally or involve the distributed layer.

```mermaid
flowchart TD
    REQ["Incoming Request"] --> IS_GOSSIP{{"op == gossipSync?"}}
    IS_GOSSIP -- yes --> GOSSIP_H["GossipHandler.handle()\nmerge table, return ack"]

    IS_GOSSIP -- no --> IS_SINGLE{{"single-node mode?"}}
    IS_SINGLE -- yes --> LOCAL["routeLocal()\nDDLHandler or DMLHandler"]

    IS_SINGLE -- no --> IS_DDL{{"op in BROADCAST_DDL\n&& not forwarded?"}}
    IS_DDL -- yes --> BCAST["broadcastDdl()\nasync fire-and-forget\nto all alive peers"]
    BCAST --> LOCAL

    IS_DDL -- no --> IS_LIST{{"op == listCollections?"}}
    IS_LIST -- yes --> LOCAL

    IS_LIST -- no --> IS_METRICS{{"op == getMetrics?"}}
    IS_METRICS -- yes --> METRICS["aggregatedMetrics()\nlocal DB + cluster stats"]

    IS_METRICS -- no --> IS_FWD{{"request.isForwarded()?"}}
    IS_FWD -- yes --> LOCAL

    IS_FWD -- no --> IS_WRITE{{"WRITE_OPS?\n(insert/update/delete)"}}
    IS_WRITE -- yes --> REP_WRITE["ReplicationCoordinator\n.handleReplicatedWrite()"]

    IS_WRITE -- no --> IS_FIND{{"op == find?"}}
    IS_FIND -- yes --> REP_READ["ReplicationCoordinator\n.handleReplicatedRead()"]
    IS_FIND -- no --> LOCAL
```

**Key behaviours:**

- `gossipSync` is always handled locally — it never gets forwarded or replicated
- `createCollection` / `dropCollection` execute locally first (client gets an immediate response) then fan out asynchronously to peers so every node keeps its schema registry in sync
- `isForwarded()` flag prevents infinite forwarding loops — a node that receives a forwarded request executes it locally and returns
- `listCollections` is always local because every node holds a full schema registry (populated via DDL broadcast)

---

## 5. Replication — Quorum Writes

**Files:** `distributed/replication/ReplicationCoordinator.java`, `distributed/partition/NodeForwarder.java`

### Default quorum settings

| Setting | Default | Meaning |
|---|---|---|
| `replicationFactor` N | 3 | Write to this many nodes |
| `writeQuorum` W | 2 | Wait for ACKs from this many before returning success |
| `readQuorum` R | 2 | Ask this many replicas on read |

With N=3, W=2: tolerates **1 node failure** without blocking writes.
With R=2: reads always overlap with at least one node that received the latest write.

### Write path step by step

```mermaid
sequenceDiagram
    participant C as Client
    participant COORD as Coordinator node
    participant RING as ConsistentHashRing
    participant RC as ReplicationCoordinator
    participant R1 as Replica 1
    participant R2 as Replica 2
    participant R3 as Replica 3 (down)
    participant HS as HintedHandoffStore

    C->>COORD: insert { collection, document }
    COORD->>RING: getReplicas(collection+":"+docId, N=3)
    RING-->>COORD: [R1, R2, R3]

    COORD->>RC: handleReplicatedWrite(request, replicas)
    RC->>RC: prepareForReplication()\nset _version=1, _updatedAt=now

    par fan-out — all replicas in parallel
        RC->>R1: forward (self → DMLHandler, local)
        RC->>R2: forward (NodeForwarder → TCP)
        RC->>R3: forward (NodeForwarder → TCP)
    end

    R1-->>RC: ACK ✓  (success=1)
    R2-->>RC: ACK ✓  (success=2 ≥ W=2 → DONE)
    Note over RC: Quorum reached — return success to client
    RC-->>C: Response OK

    R3--xRC: timeout after 5s
    RC->>HS: storeHint(R3, request)\npersist to data/hints/localhost:5003/<reqId>.json
```

### prepareForReplication

Before fanning out, the coordinator stamps the request with metadata so all replicas store **the same values**:

```java
// ReplicationCoordinator.java
if ("insert".equals(op)) {
    doc.put("_version",   1);
    doc.put("_updatedAt", Instant.now().toString());  // same timestamp for all replicas
}
if ("update".equals(op)) {
    set.put("_updatedAt", Instant.now().toString());  // coordinator sets once, forwarded as-is
}
```

Without this, each replica would set its own `_updatedAt`, creating artificial divergence.

### The forwarded flag

```java
// Request.java
public Request asForwarded() {
    return new Request(requestId, op, collection, body, /* forwarded= */ true);
}
```

When `RequestRouter` receives a request with `isForwarded() == true` it skips the replication logic and goes straight to the local `DMLHandler`. This prevents the receiving node from trying to replicate an already-replicated write.

---

## 6. Replication — Quorum Reads

For point reads (with a document ID), the coordinator asks the replica set and returns once `R` replicas respond:

```mermaid
sequenceDiagram
    participant C as Client
    participant RC as ReplicationCoordinator
    participant R1 as Replica 1
    participant R2 as Replica 2
    participant R3 as Replica 3

    C->>RC: find { id: "u1" }
    RC->>RC: getReplicas("users:u1", N=3) → [R1, R2, R3]

    par ask all replicas in parallel
        RC->>R1: find (local DMLHandler)
        RC->>R2: find (NodeForwarder)
        RC->>R3: find (NodeForwarder)
    end

    R1-->>RC: { _version: 5, _updatedAt: "2026-05-22T..." }
    R2-->>RC: { _version: 5, _updatedAt: "2026-05-22T..." }
    Note over RC: readQuorum=2 reached

    RC->>RC: mergeReadResults()\nLWW: pick highest _version\nif tie → latest _updatedAt
    RC-->>C: { document: {...} }
```

The merge step handles the case where two replicas have diverged (e.g. one missed a write). The document with the highest `_version` wins; `_updatedAt` breaks ties.

---

## 7. Scatter-Gather Reads

When a `find` request has **no document ID** (it's a filter query, not a point lookup), the coordinator cannot route to a specific replica set — the matching documents could be on any node.

```mermaid
flowchart TD
    REQ["find { filter: {age: {$gte:25}} }"] --> HAS_ID{{"request has\ndocId?"}}
    HAS_ID -- yes --> QUORUM["Quorum Read\n→ replica set of that doc"]
    HAS_ID -- no --> SCATTER

    subgraph SCATTER["Scatter-Gather"]
        SG1["fan out to ALL alive nodes\nin parallel\n(CompletableFuture per node)"]
        SG1 --> SG2["collect responses\nwait up to 5s per node"]
        SG2 --> SG3["deduplicate by doc id\n(Map: id → JsonNode)"]
        SG3 --> SG4["LWW merge across replicas\n(highest _version wins)"]
        SG4 --> SG5["return merged list\n+ count"]
    end
```

**Why deduplicate?** With replication factor 3, each document lives on 3 nodes. A scatter-gather would return 3 copies of every document without deduplication.

```java
// ReplicationCoordinator.java
Map<String, JsonNode> uniqueDocs = new HashMap<>();
for (JsonNode doc : allDocs) {
    String id = doc.path("id").asText();
    uniqueDocs.put(id, doc);   // last one wins in the loop — then LWW merge below
}
```

---

## 8. Hinted Handoff

**File:** `distributed/partition/HintedHandoffStore.java`

Hinted handoff is the durability safety net: if a replica is temporarily down during a write, the coordinator stores the write on disk so it can be replayed when the replica comes back.

### Storage layout

```
data/
  hints/
    localhost:5003/
      a1b2c3d4-req-id.json    ← serialized Request bytes
      e5f6g7h8-req-id.json
    localhost:5002/
      ...
```

Each hint file is a complete serialized `Request` stored as JSON bytes. The hint is written synchronously before the write is considered "done" at the coordinator.

### Delivery flow

```mermaid
sequenceDiagram
    participant GM as GossipMembership
    participant RR as RequestRouter
    participant RC as ReplicationCoordinator
    participant HS as HintedHandoffStore
    participant R3 as Recovered Node

    Note over R3: node restarts, gossips with higher generation

    GM->>GM: merge(R3's gossipSync)\nstatus DEAD → ALIVE
    GM->>RR: onNodeAlive(R3)
    RR->>RC: deliverHints(R3)
    RC->>HS: drainHints(R3)\n(reads all .json files, deletes them)
    HS-->>RC: [hint1, hint2, hint3]

    loop for each hint
        RC->>R3: forward(hint) via NodeForwarder
        R3-->>RC: ACK ✓
    end

    Note over HS: directory localhost:5003/ deleted\nafter all hints delivered
```

**What if hint delivery fails again?** If `forward(hint)` fails (the node went back down), the coordinator re-stores the hint:

```java
// ReplicationCoordinator.java
if (resp == null || !resp.decoded().isOk()) {
    hintStore.storeHint(targetNode, hint);  // put it back
}
```

This is best-effort eventual delivery — hints accumulate until the node stays up long enough to drain them.

---

## 9. DDL Broadcasting

**File:** `server/RequestRouter.java — broadcastDdl()`

Schema operations (`createCollection`, `dropCollection`) must be known by every node because any node can receive any request. The mechanism is simple fire-and-forget broadcasting:

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1 (receives request)
    participant N2 as Node 2
    participant N3 as Node 3

    C->>N1: createCollection "users"

    N1->>N1: DDLHandler.handle()\ncreate collection locally
    N1-->>C: { "message": "Collection created" }

    par async broadcast (fire-and-forget)
        N1->>N2: createCollection "users" (forwarded=true)
        N1->>N3: createCollection "users" (forwarded=true)
    end

    Note over N2,N3: execute locally (forwarded=true\nskips broadcast loop)
```

The broadcast uses a dedicated 4-thread `broadcastExecutor` so it never blocks the client response thread. Failures are logged but swallowed — DDL broadcast is best-effort. If a node misses the broadcast it will receive the schema the next time a DDL operation reaches it, or it can be restarted.

---

## 10. Conflict Resolution — Last Write Wins

When two replicas have diverging versions of the same document (e.g. a write reached R1 and R2 but not R3, then R3 came back up and served a read), the system uses **Last Write Wins (LWW)**:

```java
// ReplicationCoordinator.java
private boolean isBetter(JsonNode doc1, JsonNode doc2) {
    long v1 = doc1.path("_version").asLong(0);
    long v2 = doc2.path("_version").asLong(0);
    if (v1 > v2) return true;   // higher version wins
    if (v1 < v2) return false;
    // tie-break by wall-clock timestamp
    String t1 = doc1.path("_updatedAt").asText("");
    String t2 = doc2.path("_updatedAt").asText("");
    return t1.compareTo(t2) > 0;  // ISO-8601 string comparison → lexicographic = temporal
}
```

**Why `_version` first, not timestamp?** Wall clocks are not perfectly synchronized across machines. Two nodes could assign different timestamps to concurrent writes. `_version` is set by the coordinator once before broadcasting, so all replicas always receive the same value for a given write.

**Tradeoff:** LWW can lose concurrent writes. If two clients write to the same document on two different coordinators simultaneously, one write will be silently discarded. For the use cases JsonDB targets (analytics, catalog data, session state) this is acceptable.

---

## 11. Node Lifecycle

### Startup

```mermaid
flowchart LR
    START["JVM starts\nMain.main()"] --> CFG["Parse CLI args\n--port --seeds --storage ..."]
    CFG --> LOAD["database.loadExisting()\nrestore collections from disk\nreplay WAL if needed"]
    LOAD --> RING["ConsistentHashRing.addNode(self)\nsingle slot initially"]
    RING --> GOSSIP["GossipMembership(self)\nseed own entry\ngen=1, ver=0"]
    GOSSIP --> SEEDS{{"--seeds provided?"}}

    SEEDS -- yes --> TCP_START["TcpServer.start()\nmust be up before bootstrap\nso seeds can gossip back"]
    TCP_START --> HTTP_START["HttpServer.start()"]
    HTTP_START --> BOOTSTRAP["membership.bootstrap(seeds)\nsend gossipSync to each seed\nlearn their member tables"]
    BOOTSTRAP --> GOSSIP_START["membership.start()\nbegin heartbeat + failure loops"]

    SEEDS -- no --> GOSSIP_START2["membership.start()"]
    GOSSIP_START2 --> TCP_START2["TcpServer.start()"]
    TCP_START2 --> HTTP_START2["HttpServer.start()"]
```

### Ring updates triggered by gossip events

The ring stays consistent with membership via `MembershipListener` callbacks wired in `Main.java`:

```java
membership.addListener(new GossipMembership.MembershipListener() {
    public void onNodeAlive(NodeAddress node) {
        ring.addNode(node);           // add 150 vnodes to ring
        router.onNodeAlive(node);     // trigger hint delivery
    }
    public void onNodeSuspect(NodeAddress node) { /* keep in ring */ }
    public void onNodeDead(NodeAddress node) {
        ring.removeNode(node);        // remove 150 vnodes from ring
    }
});
```

A **SUSPECT** node is kept in the ring — traffic still routes to it. This avoids unnecessary disruption from transient hiccups. Only **DEAD** nodes are removed.

### Graceful shutdown

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    server.stop();       // stop accepting new TCP connections
    httpServer.stop();   // stop accepting HTTP requests
    membership.stop();   // shut down gossip schedulers
    database.close();    // flush WAL, checkpoint, close RocksDB
}));
```

---

## 12. Data Flow End-to-End

### Insert — happy path (all replicas up)

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1 (coordinator)
    participant N2 as Node 2
    participant N3 as Node 3

    C->>N1: TCP frame → insert { collection:"orders", doc:{id:"o1",...} }
    N1->>N1: WireCodec.readPayload → Request
    N1->>N1: RequestRouter.dispatch()\nop=insert, not forwarded → replication path
    N1->>N1: ConsistentHashRing.getReplicas("orders:o1", 3)\n→ [N2, N1, N3]
    N1->>N1: prepareForReplication() — stamp _version=1, _updatedAt

    par
        N1->>N1: DMLHandler.handle() — local insert\nWAL append → write file → WAL commit → index update
        N1->>N2: NodeForwarder.forward() — TCP frame (forwarded=true)
        N1->>N3: NodeForwarder.forward() — TCP frame (forwarded=true)
    end

    N1-->>N1: ACK ✓ (success=1)
    N2-->>N1: ACK ✓ (success=2 ≥ W=2)
    N1-->>C: Response OK { insertedId: "o1" }
    N3-->>N1: ACK ✓ (arrives after quorum — still applied)
```

### Find with filter — scatter-gather

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1
    participant N2 as Node 2
    participant N3 as Node 3

    C->>N1: find { filter: { age: { $gte: 25 } } }
    N1->>N1: no docId → scatter-gather path
    N1->>N1: membership.getAliveNodes() → [N1, N2, N3]

    par
        N1->>N1: DMLHandler.handle() — local find
        N1->>N2: NodeForwarder.forward()
        N1->>N3: NodeForwarder.forward()
    end

    N1-->>N1: [doc1, doc4, doc7]
    N2-->>N1: [doc2, doc4, doc8]
    N3-->>N1: [doc3, doc4, doc9]

    N1->>N1: deduplicate by id\ndoc4 appears 3× → keep once (LWW)\nmerge → [doc1..doc9 unique]
    N1-->>C: Response OK { documents:[...], count:8 }
```

---

## 13. Key Classes Quick Reference

| Class | Package | Responsibility |
|---|---|---|
| `Main` | `server` | Parse CLI, wire all components together, register shutdown hook |
| `RequestRouter` | `server` | Classify every incoming request and dispatch to local or distributed handler |
| `GossipMembership` | `distributed.membership` | Heartbeat loop, failure detection loop, member table merge |
| `GossipHandler` | `distributed.handler` | Handle incoming `gossipSync` frames, return local member table |
| `NodeState` | `distributed.membership` | Immutable `(status, generation, version)` snapshot per node |
| `ConsistentHashRing` | `distributed.ring` | MurmurHash3 ring, `getPrimary()`, `getReplicas()`, add/remove nodes |
| `PartitionRouter` | `distributed.partition` | Derive partition key, delegate to ring, expose `ownerOf()` / `replicasOf()` |
| `ReplicationCoordinator` | `distributed.replication` | Quorum writes, quorum reads, scatter-gather, hint delivery |
| `NodeForwarder` | `distributed.partition` | Open TCP socket to remote node, send frame, return response |
| `HintedHandoffStore` | `distributed.partition` | Persist failed writes to disk, drain on node recovery |

---

## Summary

```mermaid
graph TB
    subgraph "Every request enters here"
        RR["RequestRouter.dispatch()"]
    end

    RR --> G["GossipHandler\ngossipSync only"]
    RR --> DDL_LOCAL["DDLHandler\ncreateCollection / dropCollection\n+ async broadcast to peers"]
    RR --> RC["ReplicationCoordinator"]

    subgraph RC["ReplicationCoordinator"]
        WRITE["Quorum Write\nfan out to N replicas\nwait for W ACKs\nstore hints for failures"]
        READ_POINT["Quorum Read (point)\nfan out to N replicas\nwait for R responses\nLWW merge"]
        READ_SCATTER["Scatter-Gather Read\nfan out to ALL alive nodes\ndeduplicate + LWW merge"]
    end

    subgraph MEMBERSHIP["GossipMembership"]
        HB["Heartbeat loop\nevery 1s\nK=3 random peers"]
        FD["Failure detection\nevery 1s\nsuspect/dead thresholds"]
    end

    subgraph RING["ConsistentHashRing"]
        VNODES["150 vnodes per node\nMurmurHash3\nceilingEntry lookup"]
    end

    MEMBERSHIP -->|onNodeAlive| RING
    MEMBERSHIP -->|onNodeDead| RING
    RING --> RC
    RC --> NF["NodeForwarder\nTCP to remote node"]
    RC --> HS["HintedHandoffStore\ndisk-backed write buffer"]
    MEMBERSHIP -->|onNodeAlive| HS
```
