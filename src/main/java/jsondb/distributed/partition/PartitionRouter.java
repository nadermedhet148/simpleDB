package jsondb.distributed.partition;

import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.ring.ConsistentHashRing;

/**
 * Determines which node(s) own a given document.
 *
 * Phase 5 strategy: hash {@code collection + ":" + docId} — documents are spread
 * across nodes by ID.  Writes and targeted reads use {@link #replicasOf} to find
 * the replica set for a specific document.  Broad queries (no document ID) are
 * handled via scatter-gather in {@link jsondb.distributed.replication.ReplicationCoordinator}.
 */
public class PartitionRouter {

    private final ConsistentHashRing ring;
    private final NodeAddress        self;

    public PartitionRouter(ConsistentHashRing ring, NodeAddress self) {
        this.ring = ring;
        this.self = self;
    }

    /**
     * Returns the node that owns the given collection.
     * Phase 5: Also takes an optional document ID for document-level partitioning.
     */
    public NodeAddress ownerOf(String collection, String docId) {
        String key = (docId == null) ? collection : (collection + ":" + docId);
        NodeAddress owner = ring.getPrimary(key);
        return (owner != null) ? owner : self;
    }

    public NodeAddress ownerOf(String collection) {
        return ownerOf(collection, null);
    }

    /**
     * Returns up to {@code replicationFactor} nodes that should store the given document.
     */
    public java.util.List<NodeAddress> replicasOf(String collection, String docId, int replicationFactor) {
        if (ring.isEmpty()) return java.util.List.of(self);
        String key = (docId == null) ? collection : (collection + ":" + docId);
        return ring.getReplicas(key, replicationFactor);
    }

    public java.util.List<NodeAddress> replicasOf(String collection, int replicationFactor) {
        return replicasOf(collection, null, replicationFactor);
    }

    public boolean isMine(String collection, String docId) {
        return ownerOf(collection, docId).id().equals(self.id());
    }

    public boolean isMine(String collection) {
        return isMine(collection, null);
    }

    public NodeAddress getSelf() { return self; }
}
