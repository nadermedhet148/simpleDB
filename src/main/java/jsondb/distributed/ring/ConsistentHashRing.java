package jsondb.distributed.ring;

import jsondb.distributed.membership.NodeAddress;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Consistent hash ring using MurmurHash3 (128-bit, lower 64 bits) and 150 virtual nodes per
 * physical node.
 *
 * <p>Partition key strategy (Phase 5): the key is {@code collection + ":" + docId} for
 * document-level partitioning, so individual documents within the same collection are spread
 * across nodes.  When no document ID is available (DDL, collection-level ops) the caller may
 * pass just the collection name as the key.
 */
public class ConsistentHashRing {

    private static final int VIRTUAL_NODES = 150;

    private final TreeMap<Long, NodeAddress> ring = new TreeMap<>();

    public synchronized void addNode(NodeAddress node) {
        for (int i = 0; i < VIRTUAL_NODES; i++) {
            ring.put(hash(node.id() + "#" + i), node);
        }
    }

    public synchronized void removeNode(NodeAddress node) {
        for (int i = 0; i < VIRTUAL_NODES; i++) {
            ring.remove(hash(node.id() + "#" + i));
        }
    }

    /**
     * Returns the primary (owning) node for the given partition key.
     * Returns {@code null} if the ring is empty.
     */
    public synchronized NodeAddress getPrimary(String partitionKey) {
        if (ring.isEmpty()) return null;
        long key = hash(partitionKey);
        Map.Entry<Long, NodeAddress> e = ring.ceilingEntry(key);
        return (e != null) ? e.getValue() : ring.firstEntry().getValue();
    }

    /**
     * Returns up to {@code replicationFactor} distinct physical nodes starting from the
     * primary for the given key (used in Phase 4 for replica placement).
     */
    public synchronized List<NodeAddress> getReplicas(String partitionKey, int replicationFactor) {
        if (ring.isEmpty()) return List.of();
        List<NodeAddress> result = new ArrayList<>();
        Set<String>       seen   = new HashSet<>();
        long              key    = hash(partitionKey);

        // Walk from the ceiling entry, wrapping around
        for (NodeAddress addr : ring.tailMap(key).values()) {
            if (seen.add(addr.id())) result.add(addr);
            if (result.size() == replicationFactor) return result;
        }
        for (NodeAddress addr : ring.values()) {
            if (seen.add(addr.id())) result.add(addr);
            if (result.size() == replicationFactor) return result;
        }
        return result;
    }

    public synchronized boolean isEmpty() { return ring.isEmpty(); }

    public synchronized int nodeCount() {
        return (int) ring.values().stream().map(NodeAddress::id).distinct().count();
    }

    // ---- MurmurHash3 x64_128 — lower 64 bits ----

    static long hash(String key) {
        byte[] data = key.getBytes(StandardCharsets.UTF_8);
        final long c1 = 0x87c37b91114253d5L;
        final long c2 = 0x4cf5ad432745937fL;
        int  len     = data.length;
        long h1 = 0, h2 = 0;
        int  nblocks = len >>> 4;

        for (int i = 0; i < nblocks; i++) {
            long k1 = readLongLE(data, i * 16);
            long k2 = readLongLE(data, i * 16 + 8);

            k1 *= c1; k1 = Long.rotateLeft(k1, 31); k1 *= c2; h1 ^= k1;
            h1 = Long.rotateLeft(h1, 27); h1 += h2; h1 = h1 * 5 + 0x52dce729L;

            k2 *= c2; k2 = Long.rotateLeft(k2, 33); k2 *= c1; h2 ^= k2;
            h2 = Long.rotateLeft(h2, 31); h2 += h1; h2 = h2 * 5 + 0x38495ab5L;
        }

        long k1 = 0, k2 = 0;
        int  t  = nblocks * 16;
        int  rem = len & 15;

        if (rem >= 15) k2 ^= (long)(data[t+14] & 0xFF) << 48;
        if (rem >= 14) k2 ^= (long)(data[t+13] & 0xFF) << 40;
        if (rem >= 13) k2 ^= (long)(data[t+12] & 0xFF) << 32;
        if (rem >= 12) k2 ^= (long)(data[t+11] & 0xFF) << 24;
        if (rem >= 11) k2 ^= (long)(data[t+10] & 0xFF) << 16;
        if (rem >= 10) k2 ^= (long)(data[t+ 9] & 0xFF) <<  8;
        if (rem >=  9) { k2 ^= (long)(data[t+8] & 0xFF);
                         k2 *= c2; k2 = Long.rotateLeft(k2, 33); k2 *= c1; h2 ^= k2; }
        if (rem >=  8) k1 ^= (long)(data[t+7] & 0xFF) << 56;
        if (rem >=  7) k1 ^= (long)(data[t+6] & 0xFF) << 48;
        if (rem >=  6) k1 ^= (long)(data[t+5] & 0xFF) << 40;
        if (rem >=  5) k1 ^= (long)(data[t+4] & 0xFF) << 32;
        if (rem >=  4) k1 ^= (long)(data[t+3] & 0xFF) << 24;
        if (rem >=  3) k1 ^= (long)(data[t+2] & 0xFF) << 16;
        if (rem >=  2) k1 ^= (long)(data[t+1] & 0xFF) <<  8;
        if (rem >=  1) { k1 ^= (long)(data[t] & 0xFF);
                         k1 *= c1; k1 = Long.rotateLeft(k1, 31); k1 *= c2; h1 ^= k1; }

        h1 ^= len; h2 ^= len;
        h1 += h2; h2 += h1;
        h1 = fmix64(h1); h2 = fmix64(h2);
        return h1 + h2;
    }

    private static long fmix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    private static long readLongLE(byte[] data, int o) {
        return ((long)(data[o  ] & 0xFF)      )
             | ((long)(data[o+1] & 0xFF) <<  8)
             | ((long)(data[o+2] & 0xFF) << 16)
             | ((long)(data[o+3] & 0xFF) << 24)
             | ((long)(data[o+4] & 0xFF) << 32)
             | ((long)(data[o+5] & 0xFF) << 40)
             | ((long)(data[o+6] & 0xFF) << 48)
             | ((long)(data[o+7] & 0xFF) << 56);
    }
}
