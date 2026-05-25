#!/usr/bin/env python3
"""
JsonDB Load Test
================
Runs a configurable load test against the JsonDB HTTP REST API.

Usage:
    python loadtest.py [options]

Examples:
    # 30s mixed load, 20 workers
    python loadtest.py --workers 20 --duration 30

    # Pure insert benchmark, 50 workers, 60 seconds
    python loadtest.py --mode insert --workers 50 --duration 60

    # Read-heavy test, pre-seed 5000 docs
    python loadtest.py --mode find --seed-docs 5000 --workers 30

    # 3-node cluster test — any entry node will spread load across all shards.
    # Inserts are routed by document ID (Phase 5 doc-level partitioning), so
    # all three nodes participate as primary + replica owners automatically.
    python loadtest.py --host localhost --port 8081 --workers 40 --duration 60
"""

import argparse
import json
import math
import random
import string
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional

# ─────────────────────────────────────────────────────────────
# Config defaults
# ─────────────────────────────────────────────────────────────

DEFAULT_HOST       = "localhost"
DEFAULT_PORT       = 8080
DEFAULT_WORKERS    = 10
DEFAULT_DURATION   = 30        # seconds
DEFAULT_SEED_DOCS  = 500       # documents pre-inserted before the timed run
DEFAULT_MODE       = "mixed"
DEFAULT_COLLECTION = "loadtest"

# Mixed mode weights (must sum to 1.0)
MIXED_WEIGHTS = {
    "insert": 0.30,
    "find":   0.55,
    "update": 0.15,
}

# ─────────────────────────────────────────────────────────────
# Result data
# ─────────────────────────────────────────────────────────────

@dataclass
class OpResult:
    op:       str
    latency:  float   # milliseconds
    success:  bool
    error:    str = ""


class Stats:
    """Thread-safe metrics accumulator."""

    def __init__(self):
        self._lock    = threading.Lock()
        self.results: List[OpResult] = []
        self._by_op: Dict[str, List[float]] = defaultdict(list)
        self._errors: Dict[str, int]        = defaultdict(int)
        self._total   = 0
        self._success = 0

    def record(self, result: OpResult):
        with self._lock:
            self.results.append(result)
            self._total += 1
            if result.success:
                self._success += 1
                self._by_op[result.op].append(result.latency)
            else:
                self._errors[result.error] += 1

    def snapshot(self):
        with self._lock:
            return (
                self._total,
                self._success,
                dict(self._errors),
                {op: list(lats) for op, lats in self._by_op.items()},
            )


# ─────────────────────────────────────────────────────────────
# HTTP helpers  (stdlib only — no third-party deps)
# ─────────────────────────────────────────────────────────────

def _http(method: str, url: str, body=None, timeout: float = 10.0):
    data = json.dumps(body).encode() if body is not None else None
    req  = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read())
        except Exception:
            body = {"error": str(e)}
        return e.code, body
    except Exception as e:
        return 0, {"error": str(e)}


def _get(url, timeout=10.0):
    return _http("GET", url, timeout=timeout)

def _post(url, body, timeout=10.0):
    return _http("POST", url, body, timeout=timeout)

def _put(url, body, timeout=10.0):
    return _http("PUT", url, body, timeout=timeout)

def _delete(url, body=None, timeout=10.0):
    return _http("DELETE", url, body, timeout=timeout)


# ─────────────────────────────────────────────────────────────
# Document generators
# ─────────────────────────────────────────────────────────────

FIRST_NAMES = ["Alice", "Bob", "Carol", "Dave", "Eve", "Frank", "Grace",
               "Hank", "Iris", "Jack", "Kate", "Leo", "Mia", "Ned", "Olivia"]
LAST_NAMES  = ["Smith", "Jones", "Lee", "Brown", "Wilson", "Taylor",
               "Moore", "Martin", "Garcia", "Davis", "White", "Clark"]
DOMAINS     = ["gmail.com", "yahoo.com", "outlook.com", "corp.io", "dev.net"]
ROLES       = ["admin", "user", "moderator", "viewer", "editor"]
TAGS_POOL   = ["vip", "beta", "verified", "premium", "trial", "internal"]


def random_id(length=12):
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=length))


def random_doc():
    first = random.choice(FIRST_NAMES)
    last  = random.choice(LAST_NAMES)
    return {
        "id":        random_id(),
        "name":      f"{first} {last}",
        "email":     f"{first.lower()}.{last.lower()}.{random_id(4)}@{random.choice(DOMAINS)}",
        "age":       random.randint(18, 70),
        "role":      random.choice(ROLES),
        "score":     round(random.uniform(0, 100), 2),
        "active":    random.random() > 0.2,
        "tags":      random.sample(TAGS_POOL, k=random.randint(0, 3)),
        "loginCount": random.randint(0, 500),
    }


def random_filter():
    """Return a lightweight random filter — not all docs, but not too selective."""
    choice = random.randint(0, 4)
    if choice == 0:
        return {"age": {"$gte": random.randint(18, 40)}}
    elif choice == 1:
        return {"role": random.choice(ROLES)}
    elif choice == 2:
        return {"active": True}
    elif choice == 3:
        return {"score": {"$gte": random.uniform(20, 60)}}
    else:
        return {}   # match-all (tests full-scan speed)


# ─────────────────────────────────────────────────────────────
# Worker operations
# ─────────────────────────────────────────────────────────────

class Worker:
    def __init__(self, base_url: str, collection: str,
                 mode: str, doc_ids: List[str], stats: Stats, stop_event: threading.Event,
                 lag_ms: float = 0.0, jitter_ms: float = 0.0):
        self.base_url   = base_url
        self.col_url    = f"{base_url}/api/collections/{collection}"
        self.collection = collection
        self.mode       = mode
        self.doc_ids    = doc_ids     # shared list of known IDs (for finds/updates)
        self.stats      = stats
        self.stop_event = stop_event
        self.lag_ms     = lag_ms      # fixed delay added before every request
        self.jitter_ms  = jitter_ms   # random extra delay  [0, jitter_ms)
        self._ops       = list(MIXED_WEIGHTS.keys())
        self._weights   = [MIXED_WEIGHTS[op] for op in self._ops]

    def _apply_lag(self):
        delay = self.lag_ms + (random.random() * self.jitter_ms)
        if delay > 0:
            time.sleep(delay / 1000.0)

    def run(self):
        while not self.stop_event.is_set():
            op = self._pick_op()
            self._apply_lag()
            t0 = time.perf_counter()
            ok, err = self._execute(op)
            ms = (time.perf_counter() - t0) * 1000
            self.stats.record(OpResult(op=op, latency=ms, success=ok, error=err))

    def _pick_op(self):
        if self.mode != "mixed":
            return self.mode
        r = random.random()
        cumulative = 0.0
        for op, w in zip(self._ops, self._weights):
            cumulative += w
            if r < cumulative:
                return op
        return self._ops[-1]

    def _execute(self, op: str):
        try:
            if op == "insert":
                return self._insert()
            elif op == "find":
                return self._find()
            elif op == "update":
                return self._update()
            elif op == "delete":
                return self._delete()
        except Exception as e:
            return False, str(e)[:80]
        return False, "unknown op"

    def _insert(self):
        doc  = random_doc()
        code, resp = _post(f"{self.col_url}/documents", doc)
        ok = (200 <= code < 300)
        if ok and doc["id"]:
            # register ID so find/update can use it
            if len(self.doc_ids) < 50_000:
                self.doc_ids.append(doc["id"])
        return ok, "" if ok else f"HTTP {code}"

    def _find(self):
        body = {"filter": random_filter(), "limit": 10}
        code, _ = _post(f"{self.col_url}/query", body)
        ok = (200 <= code < 300)
        return ok, "" if ok else f"HTTP {code}"

    def _update(self):
        if not self.doc_ids:
            return self._insert()
        doc_id = random.choice(self.doc_ids)
        body = {
            "filter": {"id": doc_id},
            "patch":  {"$set":  {"score": round(random.uniform(0, 100), 2)},
                       "$inc":  {"loginCount": 1}},
            "multi":  False,
        }
        code, _ = _put(f"{self.col_url}/documents", body)
        ok = (200 <= code < 300)
        return ok, "" if ok else f"HTTP {code}"

    def _delete(self):
        # Delete + re-insert to keep the collection alive
        if self.doc_ids:
            doc_id = self.doc_ids.pop(random.randrange(len(self.doc_ids)))
            body = {"filter": {"id": doc_id}, "multi": False}
            code, _ = _delete(f"{self.col_url}/documents", body)
            ok = (200 <= code < 300)
            return ok, "" if ok else f"HTTP {code}"
        return self._insert()


# ─────────────────────────────────────────────────────────────
# Percentile helper
# ─────────────────────────────────────────────────────────────

def percentile(data: List[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = math.ceil(p / 100 * len(sorted_data)) - 1
    return sorted_data[max(0, idx)]


# ─────────────────────────────────────────────────────────────
# Live progress printer
# ─────────────────────────────────────────────────────────────

def live_reporter(stats: Stats, stop_event: threading.Event,
                  duration: int, start_time: float):
    prev_total = 0
    interval   = 1.0  # seconds

    print(f"\n{'─'*72}")
    print(f"  {'TIME':>5}  {'OPS/s':>7}  {'TOTAL':>7}  {'ERRORS':>7}  {'AVG ms':>8}  {'p99 ms':>8}")
    print(f"{'─'*72}")

    while not stop_event.is_set():
        time.sleep(interval)
        elapsed   = time.perf_counter() - start_time
        total, success, errors, by_op = stats.snapshot()
        delta     = total - prev_total
        ops_per_s = delta / interval
        prev_total = total
        err_count  = sum(errors.values())

        all_lats = [lat for lats in by_op.values() for lat in lats]
        avg_ms   = statistics_mean(all_lats)
        p99_ms   = percentile(all_lats, 99)

        bar_len  = int(elapsed / duration * 30)
        bar      = "█" * bar_len + "░" * (30 - bar_len)

        print(f"  {elapsed:>5.1f}s  {ops_per_s:>7.0f}  {total:>7}  {err_count:>7}  "
              f"{avg_ms:>8.2f}  {p99_ms:>8.2f}  [{bar}]")

    print(f"{'─'*72}\n")


def statistics_mean(data):
    return sum(data) / len(data) if data else 0.0


# ─────────────────────────────────────────────────────────────
# Setup / teardown
# ─────────────────────────────────────────────────────────────

def setup_collection(base_url: str, collection: str):
    # Drop if exists (ignore errors)
    _delete(f"{base_url}/api/collections/{collection}")

    body = {
        "name":   collection,
        "strict": False,
        "fields": {
            "id":         {"type": "string",  "required": True,  "unique": True},
            "name":       {"type": "string",  "required": False, "unique": False},
            "email":      {"type": "string",  "required": False, "unique": False},
            "age":        {"type": "integer", "required": False, "unique": False},
            "role":       {"type": "string",  "required": False, "unique": False},
            "score":      {"type": "float",   "required": False, "unique": False},
            "active":     {"type": "boolean", "required": False, "unique": False},
            "tags":       {"type": "array",   "required": False, "unique": False},
            "loginCount": {"type": "integer", "required": False, "unique": False},
        },
    }
    code, resp = _post(f"{base_url}/api/collections", body)
    if code not in (200, 201):
        print(f"[ERROR] Could not create collection '{collection}': {resp}")
        sys.exit(1)
    print(f"[setup] Collection '{collection}' created.")


def seed_documents(base_url: str, collection: str, count: int) -> List[str]:
    col_url = f"{base_url}/api/collections/{collection}"
    ids     = []
    batch   = 100
    print(f"[setup] Seeding {count} documents", end="", flush=True)

    for i in range(0, count, batch):
        chunk = min(batch, count - i)
        threads = []
        results = [None] * chunk
        docs    = [random_doc() for _ in range(chunk)]

        def insert_one(idx, doc=docs[0]):
            # capture doc by value
            pass

        # Insert in parallel batches
        lock = threading.Lock()

        def _insert(idx):
            doc = docs[idx]
            code, resp = _post(f"{col_url}/documents", doc)
            if 200 <= code < 300:
                with lock:
                    ids.append(doc["id"])

        ts = [threading.Thread(target=_insert, args=(j,), daemon=True) for j in range(chunk)]
        for t in ts: t.start()
        for t in ts: t.join()

        print(".", end="", flush=True)

    print(f" done ({len(ids)} inserted)")
    return ids


def teardown_collection(base_url: str, collection: str, silent_if_missing: bool = False):
    code, resp = _delete(f"{base_url}/api/collections/{collection}")
    if 200 <= code < 300:
        print(f"\n[teardown] Collection '{collection}' dropped.")
    elif silent_if_missing and code in (404, 500):
        print(f"\n[teardown] Collection '{collection}' not found — nothing to drop.")
    else:
        print(f"\n[teardown] Could not drop collection '{collection}' (HTTP {code}).")


# ─────────────────────────────────────────────────────────────
# Report
# ─────────────────────────────────────────────────────────────

def print_report(stats: Stats, elapsed: float, workers: int, mode: str, seed_docs: int,
                 lag_ms: float = 0.0, jitter_ms: float = 0.0):
    total, success, errors, by_op = stats.snapshot()
    err_total = total - success
    all_lats  = [lat for lats in by_op.values() for lat in lats]

    print("=" * 72)
    print("  JSONDB LOAD TEST REPORT")
    print("=" * 72)
    lag_desc = f"{lag_ms}ms" + (f" ±{jitter_ms}ms jitter" if jitter_ms > 0 else "") if lag_ms > 0 or jitter_ms > 0 else "none"
    print(f"  Mode          : {mode}")
    print(f"  Workers       : {workers}")
    print(f"  Duration      : {elapsed:.1f}s")
    print(f"  Artificial lag: {lag_desc}")
    print(f"  Seed docs     : {seed_docs}")
    print()
    print(f"  Total ops     : {total:,}")
    print(f"  Successful    : {success:,}")
    print(f"  Errors        : {err_total:,}  ({err_total/max(total,1)*100:.1f}%)")
    print(f"  Throughput    : {success/elapsed:,.1f} ops/sec")
    print()

    if all_lats:
        print(f"  Latency (all ops):")
        print(f"    min    = {min(all_lats):>8.2f} ms")
        print(f"    mean   = {statistics_mean(all_lats):>8.2f} ms")
        print(f"    p50    = {percentile(all_lats, 50):>8.2f} ms")
        print(f"    p90    = {percentile(all_lats, 90):>8.2f} ms")
        print(f"    p95    = {percentile(all_lats, 95):>8.2f} ms")
        print(f"    p99    = {percentile(all_lats, 99):>8.2f} ms")
        print(f"    max    = {max(all_lats):>8.2f} ms")
    print()

    if len(by_op) > 1:
        print(f"  Breakdown by operation:")
        header = f"    {'OP':<10}  {'COUNT':>8}  {'OPS/s':>8}  {'AVG ms':>8}  {'p99 ms':>8}"
        print(header)
        print(f"    {'-'*10}  {'-'*8}  {'-'*8}  {'-'*8}  {'-'*8}")
        for op in sorted(by_op.keys()):
            lats   = by_op[op]
            count  = len(lats)
            ops_s  = count / elapsed
            avg    = statistics_mean(lats)
            p99    = percentile(lats, 99)
            print(f"    {op:<10}  {count:>8,}  {ops_s:>8.1f}  {avg:>8.2f}  {p99:>8.2f}")
        print()

    if errors:
        print(f"  Error breakdown:")
        for err, cnt in sorted(errors.items(), key=lambda x: -x[1]):
            print(f"    {cnt:>6}x  {err}")
        print()

    print("=" * 72)


# ─────────────────────────────────────────────────────────────
# Health check
# ─────────────────────────────────────────────────────────────

def health_check(base_url: str):
    print(f"[check] Connecting to {base_url} ...", end=" ", flush=True)
    code, resp = _get(f"{base_url}/api/metrics", timeout=5.0)
    if code == 200:
        uptime = resp.get("uptimeMs", "?")
        backend = resp.get("storageBackend", "?")
        print(f"OK  (storage={backend}, uptime={uptime}ms)")
        return True
    elif code == 0:
        print(f"FAILED — {resp.get('error', 'no response')}")
        return False
    else:
        print(f"FAILED — HTTP {code}")
        return False


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="JsonDB HTTP load tester",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--host",       default=DEFAULT_HOST,       help="JsonDB HTTP host (default: localhost)")
    p.add_argument("--port",       default=DEFAULT_PORT, type=int, help="JsonDB HTTP port (default: 8080)")
    p.add_argument("-w", "--workers",  default=DEFAULT_WORKERS,   type=int, help="Concurrent worker threads (default: 10)")
    p.add_argument("-d", "--duration", default=DEFAULT_DURATION,  type=int, help="Test duration in seconds (default: 30)")
    p.add_argument("-m", "--mode",     default=DEFAULT_MODE,
                   choices=["insert", "find", "update", "delete", "mixed"],
                   help="Operation mode (default: mixed)")
    p.add_argument("-n", "--seed-docs", default=DEFAULT_SEED_DOCS, type=int,
                   help="Documents to pre-insert before timed run (default: 500)")
    p.add_argument("--collection",  default=DEFAULT_COLLECTION, help="Collection name (default: loadtest)")
    p.add_argument("--no-cleanup",  action="store_true", help="Keep collection after test (do not drop it)")
    p.add_argument("--no-reset",    action="store_true", help="Skip drop+recreate at start — reuse existing collection and its data")
    p.add_argument("--drop",        action="store_true", help="Just drop the collection and exit, no test run")
    p.add_argument("--warmup",      default=3, type=int,          help="Warmup seconds before measuring (default: 3)")
    p.add_argument("--lag",    default=0.0, type=float,
                   help="Fixed artificial lag added before every request in ms (default: 0)")
    p.add_argument("--jitter", default=0.0, type=float,
                   help="Random extra lag [0, jitter) added on top of --lag in ms (default: 0)")
    return p.parse_args()


def main():
    args     = parse_args()
    base_url = f"http://{args.host}:{args.port}"

    print()
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║              JsonDB Load Test                                ║")
    print("╚══════════════════════════════════════════════════════════════╝")
    lag_desc = ""
    if args.lag > 0 or args.jitter > 0:
        lag_desc = f"{args.lag}ms lag"
        if args.jitter > 0:
            lag_desc += f" ±{args.jitter}ms jitter"
    print(f"  target     : {base_url}")
    print(f"  mode       : {args.mode}")
    print(f"  workers    : {args.workers}")
    print(f"  duration   : {args.duration}s  (+{args.warmup}s warmup)")
    print(f"  seed docs  : {args.seed_docs}")
    print(f"  collection : {args.collection}")
    print(f"  lag        : {lag_desc if lag_desc else 'none'}")
    print()

    # 1. Health check
    if not health_check(base_url):
        print("\n[ERROR] Server is not reachable. Start JsonDB first:")
        print(f"  java -jar target/jsondb-1.0-SNAPSHOT-jar-with-dependencies.jar --http-port {args.port}")
        sys.exit(1)

    # --drop mode: just delete the collection and exit
    if args.drop:
        teardown_collection(base_url, args.collection, silent_if_missing=True)
        sys.exit(0)

    # 2. Setup collection
    if args.no_reset:
        print(f"[setup] Reusing existing collection '{args.collection}' (--no-reset).")
    else:
        setup_collection(base_url, args.collection)

    # 3. Seed documents (skipped when reusing an existing collection)
    doc_ids: List[str] = []
    if args.seed_docs > 0 and not args.no_reset:
        doc_ids = seed_documents(base_url, args.collection, args.seed_docs)

    # 4. Warmup
    if args.warmup > 0:
        print(f"\n[warmup] Running {args.warmup}s warmup (not measured) ...", flush=True)
        warmup_stop  = threading.Event()
        warmup_stats = Stats()
        warmup_workers = [
            threading.Thread(
                target=Worker(base_url, args.collection, args.mode,
                              list(doc_ids), warmup_stats, warmup_stop,
                              args.lag, args.jitter).run,
                daemon=True,
            )
            for _ in range(min(args.workers, 5))
        ]
        for t in warmup_workers: t.start()
        time.sleep(args.warmup)
        warmup_stop.set()
        for t in warmup_workers: t.join(timeout=2)
        print(f"[warmup] done")

    # 5. Timed run
    stats      = Stats()
    stop_event = threading.Event()

    # Shared doc_ids list — workers append new IDs as they insert
    shared_ids: List[str] = list(doc_ids)

    workers = [
        threading.Thread(
            target=Worker(base_url, args.collection, args.mode,
                          shared_ids, stats, stop_event,
                          args.lag, args.jitter).run,
            daemon=True,
        )
        for _ in range(args.workers)
    ]

    start_time = time.perf_counter()

    # Live reporter
    reporter = threading.Thread(
        target=live_reporter,
        args=(stats, stop_event, args.duration, start_time),
        daemon=True,
    )
    reporter.start()

    for t in workers: t.start()

    try:
        time.sleep(args.duration)
    except KeyboardInterrupt:
        print("\n[interrupted] stopping early ...")

    stop_event.set()
    for t in workers: t.join(timeout=5)
    elapsed = time.perf_counter() - start_time

    # Wait for reporter to print its last separator
    reporter.join(timeout=2)

    # 6. Report
    print_report(stats, elapsed, args.workers, args.mode, args.seed_docs,
                 args.lag, args.jitter)

    # 7. Cleanup
    if not args.no_cleanup:
        teardown_collection(base_url, args.collection)
    else:
        print(f"[teardown] Skipped — collection '{args.collection}' kept.")


if __name__ == "__main__":
    main()
