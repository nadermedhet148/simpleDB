# Indexing in SimpleDB

SimpleDB uses a **two-tier indexing architecture**: a fast in-memory hash index for unique-field equality lookups, and a persistent RocksDB LSM-tree index for all other queries.

---

## Table of Contents

- [Overview](#overview)
- [Index Types](#index-types)
- [Data Model Inside RocksDB](#data-model-inside-rocksdb)
- [Key Encoding](#key-encoding)
- [Write Path](#write-path)
- [Query Execution Path](#query-execution-path)
- [Crash Recovery & Rebuild](#crash-recovery--rebuild)
- [Class Map](#class-map)

---

## Overview

```
┌──────────────────────────────────────────────────────────┐
│                        Query                             │
└────────────────────────┬─────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────┐
│                   QueryExecutor                          │
│                                                          │
│   1. CollectionIndex (in-memory hash)  ──► O(1)          │
│         │ miss                                           │
│   2. IndexedQueryPlanner + RocksDB     ──► O(log N)      │
│         │ no index available                             │
│   3. Full document scan                ──► O(N)          │
└──────────────────────────────────────────────────────────┘
```

---

## Index Types

### Tier 1 — In-Memory Hash Index (`CollectionIndex`)

- One `ConcurrentHashMap<fieldValue, docId>` per **unique** field.
- Built on startup by scanning all documents.
- Maintained synchronously on every insert / update / delete.
- Only supports **exact equality** lookups (`EqFilter`).
- Fastest path: O(1) with zero disk I/O.

```
fieldValue (String)  →  docId (String)
"alice@example.com"  →  "user-001"
"bob@example.com"    →  "user-042"
```

### Tier 2 — RocksDB Field Index (`RocksDbFieldIndex`)

- One **RocksDB column family** per indexed field inside a single RocksDB instance per collection.
- Managed by `IndexManager`, which owns the RocksDB instance.
- Supports:
  - **Point lookup** (`EqFilter`) → `db.get(cfHandle, encodedKey)`
  - **Range scan** (`ComparisonFilter` GT / GTE / LT / LTE) → `RocksIterator`
- Indexable field types: `STRING`, `INTEGER`, `FLOAT`, `BOOLEAN`.
- `ARRAY` and `OBJECT` fields cannot be indexed.

```
┌─────────────────────────────────────────────────────┐
│           RocksDB instance  (per collection)        │
│                                                     │
│  ┌─────────────┐  ┌───────────┐  ┌──────────────┐  │
│  │   default   │  │  __meta   │  │  email (CF)  │  │
│  │  (unused)   │  │ fingerprint│  │              │  │
│  └─────────────┘  └───────────┘  │  key → value │  │
│                                  │  ──────────  │  │
│  ┌─────────────────────────────┐ │  enc("alice")│  │
│  │       age (CF)              │ │   → ["u-01"] │  │
│  │  enc(18) → ["u-05","u-12"] │ │  enc("bob")  │  │
│  │  enc(25) → ["u-01"]        │ │   → ["u-42"] │  │
│  └─────────────────────────────┘ └──────────────┘  │
└─────────────────────────────────────────────────────┘
```

---

## Data Model Inside RocksDB

Each entry in a column family maps an **encoded field value** to a **sorted JSON array of document IDs**:

```
Key:   TypedKeyEncoder.encode(fieldType, fieldValue)   →  byte[]
Value: sorted JSON array of document IDs              →  ["id1","id2"]
```

For `unique` fields the array always has at most **one** entry.

```
Field: age (INTEGER, not unique)

  Encoded key        Raw value (JSON)
  ───────────────    ─────────────────────────────
  0x8000000000000012  →  ["user-005","user-012"]
  0x8000000000000019  →  ["user-001"]
  0x8000000000000041  →  ["user-033","user-099"]
```

---

## Key Encoding

`TypedKeyEncoder` converts field values to **byte-comparable** byte arrays so that RocksDB's lexicographic iterator order matches the natural numeric/string order.

```
┌──────────┬──────────────────────────────────────────────────────┐
│ Type     │ Encoding                                             │
├──────────┼──────────────────────────────────────────────────────┤
│ STRING   │ Raw UTF-8 bytes  (lexicographic order preserved)     │
│ INTEGER  │ 8-byte big-endian, sign bit XOR'd with 0x8000...     │
│          │   → negatives sort before positives                  │
│ FLOAT    │ 8-byte IEEE 754 with sign adjustment:                │
│          │   positive: flip sign bit only                       │
│          │   negative: flip all bits                            │
│ BOOLEAN  │ 1 byte: 0x00 = false, 0x01 = true                   │
└──────────┴──────────────────────────────────────────────────────┘
```

**Why sign-bit flipping for integers?**

Raw two's-complement stores `-1` as `0xFFFF...` and `+1` as `0x0000...01`.
Unsigned byte comparison would sort `-1` **after** `+1`, which is wrong.
Flipping the sign bit maps the number line to the unsigned byte space correctly:

```
Long.MIN_VALUE  → 0x0000000000000000  (sorts first)
-1              → 0x7FFFFFFFFFFFFFFF
 0              → 0x8000000000000000
+1              → 0x8000000000000001
Long.MAX_VALUE  → 0xFFFFFFFFFFFFFFFF  (sorts last)
```

---

## Write Path

Every write goes through WAL first, then the document store, then the index — ensuring the index is never ahead of durable data.

```
INSERT
  │
  ├─ 1. IndexManager.checkUnique(doc)
  │       └─ RocksDbFieldIndex.lookup(value)  →  throw DuplicateKeyException if found
  │
  ├─ 2. WAL: write intent record
  │
  ├─ 3. Write document file (atomic)
  │
  ├─ 4. WAL: commit record  (gets LSN)
  │
  └─ 5. IndexManager.onInsert(doc)
           └─ for each indexed field:
                RocksDbFieldIndex.onInsert(doc)
                  ├─ encode field value → key
                  ├─ db.get(cfHandle, key) → existing IDs
                  ├─ append docId, sort
                  └─ db.put(cfHandle, key, serialized IDs)


UPDATE
  │
  ├─ 1. Read old document
  ├─ 2. WAL + write new document + WAL commit
  └─ 3. IndexManager.onUpdate(oldDoc, newDoc)
           └─ RocksDbFieldIndex.onUpdate()
                ├─ skip if field value unchanged
                ├─ onDelete(oldDoc)  →  remove old key entry
                └─ onInsert(newDoc)  →  add new key entry


DELETE
  │
  ├─ 1. Read document (for index update)
  ├─ 2. WAL + delete document file + WAL commit
  └─ 3. IndexManager.onDelete(doc)
           └─ RocksDbFieldIndex.onDelete()
                ├─ encode field value → key
                ├─ remove docId from ID list
                └─ db.delete(key) if list empty, else db.put(key, remaining IDs)
```

---

## Query Execution Path

```
QueryExecutor.execute(plan, storage, indexes, inMemoryIndexes)
│
├── Filter is EqFilter AND inMemoryIndexes present?
│       │
│       └── YES: CollectionIndex.lookup(fieldValue)  →  O(1)
│                  ├── found → fetch doc, re-apply filter, project, return
│                  └── not found (unique field) → return []
│
├── IndexedQueryPlanner.plan(filter, indexes)
│       │
│       ├── EqFilter on indexed field
│       │       └── IndexScan(point = value)
│       │             └── FieldIndex.lookup(value)  →  O(log N)
│       │
│       ├── ComparisonFilter (GT/GTE) on indexed field
│       │       └── IndexScan(rangeFrom = value)
│       │             └── FieldIndex.range(value, null)  →  O(log N + K)
│       │
│       ├── ComparisonFilter (LT/LTE) on indexed field
│       │       └── IndexScan(rangeTo = value)
│       │             └── FieldIndex.range(null, value)  →  O(log N + K)
│       │
│       ├── AndFilter  →  recurse into children, use first indexable sub-filter
│       │
│       └── OrFilter / NotFilter / RegexFilter / ContainsFilter
│               └── NO INDEX — falls through to full scan
│
├── Index found → fetch each candidate doc by ID, re-apply full filter
│
└── No index → storage.findAll() → filter all docs  →  O(N)
│
└── (all paths) → sort → skip(offset) → limit → project → return
```

**Range scan detail (RocksDB iterator):**

```
iter.seek(fromKey)               ← position at first key ≥ fromKey
while iter.isValid():
    if compareBytes(iter.key(), toKey) > 0: break
    collect deserialize(iter.value())   ← list of doc IDs at this key
    iter.next()
```

---

## Crash Recovery & Rebuild

```
Collection open
  │
  ├── Delete .clean_shutdown marker
  │
  ├── IndexManager(indexDir, schema)
  │       ├── Open RocksDB (creates missing column families)
  │       └── checkNeedsRebuild()
  │               ├── Read __meta["schema_fingerprint"]
  │               ├── Compute current fingerprint:
  │               │     sorted(field:type:isUnique) joined by ","
  │               │     e.g. "age:INTEGER:false,email:STRING:true"
  │               └── fingerprint missing OR mismatch → needsRebuild = true
  │
  ├── needsRebuild OR .clean_shutdown missing?
  │       │
  │       └── YES: IndexManager.rebuildAll(storage.findAll())
  │                   ├── for each FieldIndex: clear CF then re-insert all docs
  │                   └── persist new fingerprint to __meta
  │
  └── Ready to accept requests


Collection close (clean shutdown)
  │
  ├── IndexManager.close()
  └── Write .clean_shutdown marker
```

**Schema fingerprint example:**

```
Fields: email (STRING, unique=true), age (INTEGER, unique=false)

Fingerprint: "age:INTEGER:false,email:STRING:true"
                ^sorted alphabetically^
```

If a field is added, removed, or its type/uniqueness changes, the fingerprint changes and a full rebuild is triggered on next open.

---

## Class Map

```
jsondb/
├── core/
│   ├── engine/
│   │   └── CollectionIndex.java       ← In-memory hash index (Tier 1)
│   └── query/
│       ├── QueryExecutor.java         ← Orchestrates all three query paths
│       ├── IndexedQueryPlanner.java   ← Decides which index + scan type to use
│       └── filter/
│           ├── EqFilter.java          ← Equality predicate
│           └── ComparisonFilter.java  ← GT / GTE / LT / LTE predicates
└── storage/
    ├── api/
    │   └── StorageBackend.java        ← getIndexManager() hook
    ├── disk/
    │   └── DiskStorageBackend.java    ← Coordinates WAL + docs + index
    └── index/
        ├── FieldIndex.java            ← Interface: lookup / range / write hooks
        ├── RocksDbFieldIndex.java     ← LSM index per field (Tier 2)
        ├── IndexManager.java          ← Owns RocksDB instance per collection
        └── TypedKeyEncoder.java       ← Byte-comparable key encoding
```
