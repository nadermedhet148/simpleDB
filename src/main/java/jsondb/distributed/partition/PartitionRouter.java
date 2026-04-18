package jsondb.distributed.partition;

import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.ring.ConsistentHashRing;

/**
 * Determines which node owns a given collection.
 *
 * Phase 3 strategy: hash the collection name — entire collection lives on one node.
 * Document-level partitioning (hash document id) is introduced in Phase 5.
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
