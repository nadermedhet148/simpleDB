package jsondb.distributed.replication;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.distributed.membership.GossipMembership;
import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.partition.HintedHandoffStore;
import jsondb.distributed.partition.NodeForwarder;
import jsondb.distributed.partition.PartitionRouter;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.server.DMLHandler;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.logging.Logger;

/**
 * Orchestrates quorum-based reads and writes across replicas.
 * Handles replication, conflict resolution (LWW), and hinted handoff triggering.
 */
public class ReplicationCoordinator {
    private static final Logger LOG = Logger.getLogger(ReplicationCoordinator.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final PartitionRouter    partitionRouter;
    private final NodeForwarder      forwarder;
    private final HintedHandoffStore hintStore;
    private final DMLHandler         dmlHandler;
    private final GossipMembership   membership; // Phase 5: needed for scatter-gather
    
    private final int replicationFactor;
    private final int writeQuorum;
    private final int readQuorum;

    private final ExecutorService replicationExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "replication-worker");
        t.setDaemon(true);
        return t;
    });

    public ReplicationCoordinator(PartitionRouter partitionRouter, 
                                  NodeForwarder forwarder, 
                                  HintedHandoffStore hintStore,
                                  DMLHandler dmlHandler,
                                  GossipMembership membership) {
        this(partitionRouter, forwarder, hintStore, dmlHandler, membership, 3, 2, 2);
    }

    public ReplicationCoordinator(PartitionRouter partitionRouter, 
                                  NodeForwarder forwarder, 
                                  HintedHandoffStore hintStore,
                                  DMLHandler dmlHandler,
                                  GossipMembership membership,
                                  int replicationFactor,
                                  int writeQuorum,
                                  int readQuorum) {
        this.partitionRouter = partitionRouter;
        this.forwarder = forwarder;
        this.hintStore = hintStore;
        this.dmlHandler = dmlHandler;
        this.membership = membership;
        this.replicationFactor = replicationFactor;
        this.writeQuorum = writeQuorum;
        this.readQuorum = readQuorum;
    }

    /**
     * Entry point for a DML write request (insert, update, delete) that needs replication.
     *
     * <p>Phase 5 routing rules:
     * <ul>
     *   <li>insert — always has a document-level ID; route to replicas of {@code collection:docId}.</li>
     *   <li>update/delete with an {@code id} filter — route to replicas of {@code collection:docId}.</li>
     *   <li>update/delete with a non-ID filter — scatter to ALL alive nodes; each shard runs the
     *       filter over its local subset of documents and returns partial counts that are merged here.</li>
     * </ul>
     */
    public Response handleReplicatedWrite(Request request) {
        String collection = request.getCollection();
        String docId      = request.getDocumentId();
        String op         = request.getOp();

        // Non-ID update/delete: must fan out to every shard
        if (docId == null && !"insert".equals(op)) {
            return executeScatterWrite(request);
        }

        List<NodeAddress> replicas = partitionRouter.replicasOf(collection, docId, replicationFactor);
        Request preparedRequest = prepareForReplication(request);
        return executeQuorumWrite(preparedRequest, replicas);
    }

    /**
     * Fans a write (update/delete without a specific document ID) out to every alive node.
     * Each node runs the filter over its local shard and returns a partial count; results are
     * summed and returned to the caller as if the operation ran on a single node.
     */
    private Response executeScatterWrite(Request request) {
        List<NodeAddress> targets = membership != null ? membership.getAliveNodes() : List.of();
        NodeAddress self = partitionRouter.getSelf();

        if (targets.isEmpty()) {
            return dmlHandler.handle(request.asForwarded());
        }

        List<CompletableFuture<Response>> futures = new ArrayList<>();
        for (NodeAddress node : targets) {
            Request fwd = request.asForwarded();
            if (node.id().equals(self.id())) {
                futures.add(CompletableFuture.supplyAsync(() -> dmlHandler.handle(fwd), replicationExecutor));
            } else {
                futures.add(CompletableFuture.supplyAsync(() -> forwarder.forward(node, fwd), replicationExecutor));
            }
        }

        int totalMatched  = 0;
        int totalModified = 0;
        int totalDeleted  = 0;
        long deadline = System.currentTimeMillis() + 5_000;

        for (CompletableFuture<Response> future : futures) {
            try {
                long wait = deadline - System.currentTimeMillis();
                Response resp = future.get(Math.max(1, wait), TimeUnit.MILLISECONDS);
                if (resp != null) {
                    Response decoded = resp.decoded();
                    if (decoded.isOk() && decoded.getBody() != null) {
                        totalMatched  += decoded.getBody().path("matchedCount").asInt(0);
                        totalModified += decoded.getBody().path("modifiedCount").asInt(0);
                        totalDeleted  += decoded.getBody().path("deletedCount").asInt(0);
                    }
                }
            } catch (Exception e) {
                LOG.warning("Scatter-write branch failed: " + e.getMessage());
            }
        }

        String op = request.getOp();
        ObjectNode responseBody = MAPPER.createObjectNode();
        if ("update".equals(op)) {
            responseBody.put("matchedCount",  totalMatched);
            responseBody.put("modifiedCount", totalModified);
        } else {
            responseBody.put("deletedCount", totalDeleted);
        }
        return Response.ok(request.getRequestId(), responseBody);
    }

    /**
     * Entry point for a DML read request (find) that needs quorum reading.
     */
    public Response handleReplicatedRead(Request request) {
        String collection = request.getCollection();
        String docId = request.getDocumentId();

        if (docId == null && !"listCollections".equals(request.getOp())) {
            // Scatter-gather for queries without a specific document ID
            return executeScatterGather(request);
        }

        List<NodeAddress> replicas = partitionRouter.replicasOf(collection, docId, replicationFactor);
        return executeQuorumRead(request, replicas);
    }

    private Response executeScatterGather(Request request) {
        List<NodeAddress> targets = membership != null ? membership.getAliveNodes() : List.of();
        if (targets.isEmpty()) {
            return dmlHandler.handle(request);
        }

        List<CompletableFuture<Response>> futures = new ArrayList<>();
        NodeAddress self = (membership != null) ? membership.getSelf() : null;

        for (NodeAddress node : targets) {
            if (self != null && node.id().equals(self.id())) {
                futures.add(CompletableFuture.supplyAsync(() -> dmlHandler.handle(request), replicationExecutor));
            } else {
                futures.add(CompletableFuture.supplyAsync(() -> forwarder.forward(node, request.asForwarded()), replicationExecutor));
            }
        }

        List<JsonNode> allDocs = new ArrayList<>();
        for (CompletableFuture<Response> future : futures) {
            try {
                Response resp = future.get(5, TimeUnit.SECONDS);
                if (resp != null && resp.decoded().isOk()) {
                    JsonNode body = resp.decoded().getBody();
                    JsonNode docs = body.get("documents");
                    if (docs != null && docs.isArray()) {
                        for (JsonNode doc : docs) allDocs.add(doc);
                    }
                }
            } catch (Exception e) {
                LOG.warning("Scatter-gather branch failed: " + e.getMessage());
            }
        }

        // Deduplicate by id across shards (a doc replicated to N nodes appears N times)
        Map<String, JsonNode> uniqueDocs = new LinkedHashMap<>();
        for (JsonNode doc : allDocs) {
            String id = doc.path("id").asText(null);
            if (id == null) continue;
            JsonNode existing = uniqueDocs.get(id);
            // Keep the highest-version copy (LWW — same logic as quorum read merge)
            if (existing == null || isBetter(doc, existing)) {
                uniqueDocs.put(id, doc);
            }
        }
        List<JsonNode> merged = new ArrayList<>(uniqueDocs.values());

        // Apply global skip/limit so the client gets exactly what it asked for
        JsonNode body = request.getBody();
        if (body != null) {
            int skip  = body.path("skip").asInt(0);
            int limit = body.path("limit").asInt(0);
            if (skip > 0) {
                merged = merged.subList(Math.min(skip, merged.size()), merged.size());
            }
            if (limit > 0 && merged.size() > limit) {
                merged = merged.subList(0, limit);
            }
        }

        ArrayNode array = MAPPER.createArrayNode();
        merged.forEach(array::add);

        ObjectNode responseBody = MAPPER.createObjectNode();
        responseBody.set("documents", array);
        responseBody.put("count", merged.size());
        return Response.ok(request.getRequestId(), responseBody);
    }

    private Request prepareForReplication(Request request) {
        // Mark as forwarded to prevent the receiving node from trying to replicate it again
        String op = request.getOp();
        if ("insert".equals(op)) {
            ObjectNode doc = (ObjectNode) request.getBody().path("document").deepCopy();
            // Coordinator sets server-managed metadata if not already set (e.g. by another coordinator)
            if (!doc.has("_version")) doc.put("_version", 1);
            if (!doc.has("_updatedAt")) doc.put("_updatedAt", Instant.now().toString());
            
            ObjectNode body = MAPPER.createObjectNode();
            body.set("document", doc);
            return new Request(request.getRequestId(), op, request.getCollection(), body, true);
        } else if ("update".equals(op)) {
            ObjectNode body = (ObjectNode) request.getBody().deepCopy();
            ObjectNode patch = (ObjectNode) body.path("patch");
            if (patch.isMissingNode()) {
                patch = MAPPER.createObjectNode();
                body.set("patch", patch);
            }
            
            ObjectNode set = (ObjectNode) patch.path("$set");
            if (set.isMissingNode()) {
                set = MAPPER.createObjectNode();
                patch.set("$set", set);
            }
            // Coordinator sets fixed timestamp for all replicas
            set.put("_updatedAt", Instant.now().toString());
            
            // Note: _version is handled via $inc in PatchApplicator if not provided here.
            // But we can also set it explicitly here if we want more control.
            
            return new Request(request.getRequestId(), op, request.getCollection(), body, true);
        }
        return request.asForwarded();
    }

    private Response executeQuorumWrite(Request request, List<NodeAddress> replicas) {
        List<CompletableFuture<Response>> futures = new ArrayList<>();
        NodeAddress self = partitionRouter.getSelf();

        for (NodeAddress replica : replicas) {
            if (replica.id().equals(self.id())) {
                futures.add(CompletableFuture.supplyAsync(() -> dmlHandler.handle(request), replicationExecutor));
            } else {
                futures.add(CompletableFuture.supplyAsync(() -> {
                    Response resp = forwarder.forward(replica, request);
                    if (resp == null || !resp.decoded().isOk()) {
                        hintStore.storeHint(replica, request);
                    }
                    return resp;
                }, replicationExecutor));
            }
        }

        int successes = 0;
        Response lastOkResponse = null;
        Response firstErrorResponse = null;
        
        long deadline = System.currentTimeMillis() + 5000;
        for (CompletableFuture<Response> future : futures) {
            try {
                long wait = deadline - System.currentTimeMillis();
                Response resp = future.get(Math.max(1, wait), TimeUnit.MILLISECONDS);
                if (resp != null && resp.decoded().isOk()) {
                    successes++;
                    lastOkResponse = resp;
                } else if (firstErrorResponse == null) {
                    firstErrorResponse = resp;
                }
            } catch (Exception e) {
                // timeout or execution exception
            }
            if (successes >= writeQuorum) break;
        }

        if (successes >= writeQuorum) {
            return lastOkResponse;
        } else {
            return (firstErrorResponse != null) ? firstErrorResponse : 
                Response.error(request.getRequestId(), "QUORUM_FAILED", 
                "Only " + successes + " ACKs out of " + writeQuorum + " required");
        }
    }

    private Response executeQuorumRead(Request request, List<NodeAddress> replicas) {
        List<CompletableFuture<Response>> futures = new ArrayList<>();
        NodeAddress self = partitionRouter.getSelf();
        // Must mark as forwarded so the receiving node routes directly to dmlHandler
        // instead of triggering another quorum read, which would create a recursive
        // cascade and exhaust the 5s deadline before responses can accumulate.
        Request forwardedRequest = request.asForwarded();

        for (NodeAddress replica : replicas) {
            if (replica.id().equals(self.id())) {
                futures.add(CompletableFuture.supplyAsync(() -> dmlHandler.handle(request), replicationExecutor));
            } else {
                futures.add(CompletableFuture.supplyAsync(() -> forwarder.forward(replica, forwardedRequest), replicationExecutor));
            }
        }

        List<Response> successfulResponses = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 5000;
        for (CompletableFuture<Response> future : futures) {
            try {
                long wait = deadline - System.currentTimeMillis();
                Response resp = future.get(Math.max(1, wait), TimeUnit.MILLISECONDS);
                if (resp != null && resp.decoded().isOk()) {
                    successfulResponses.add(resp.decoded());
                }
            } catch (Exception e) {}
            if (successfulResponses.size() >= readQuorum) break;
        }

        if (successfulResponses.size() < readQuorum) {
            return Response.error(request.getRequestId(), "QUORUM_FAILED",
                "Only " + successfulResponses.size() + " responses out of " + readQuorum + " required");
        }

        return mergeReadResults(request.getRequestId(), successfulResponses);
    }

    /**
     * Drains and delivers any hints stored for the given node.
     * Called when gossip detects a node recovery (DEAD -> ALIVE).
     */
    public void deliverHints(NodeAddress targetNode) {
        List<Request> hints = hintStore.drainHints(targetNode);
        if (hints.isEmpty()) return;

        LOG.info("Delivering " + hints.size() + " hints to " + targetNode.id());
        for (Request hint : hints) {
            replicationExecutor.submit(() -> {
                try {
                    Response resp = forwarder.forward(targetNode, hint);
                    if (resp == null || !resp.decoded().isOk()) {
                        LOG.warning("Failed to deliver hint " + hint.getRequestId() + " to " + targetNode.id() + ", re-storing");
                        hintStore.storeHint(targetNode, hint);
                    }
                } catch (Exception e) {
                    LOG.warning("Error delivering hint " + hint.getRequestId() + ": " + e.getMessage());
                    hintStore.storeHint(targetNode, hint);
                }
            });
        }
    }

    private Response mergeReadResults(String requestId, List<Response> responses) {
        Map<String, JsonNode> bestDocs = new HashMap<>();
        
        for (Response resp : responses) {
            JsonNode docs = resp.getBody().get("documents");
            if (docs != null && docs.isArray()) {
                for (JsonNode doc : docs) {
                    String id = doc.get("id").asText();
                    if (!bestDocs.containsKey(id) || isBetter(doc, bestDocs.get(id))) {
                        bestDocs.put(id, doc);
                    }
                }
            }
        }

        ArrayNode arr = MAPPER.createArrayNode();
        bestDocs.values().forEach(arr::add);
        
        ObjectNode body = MAPPER.createObjectNode();
        body.set("documents", arr);
        body.put("count", bestDocs.size());
        return Response.ok(requestId, body);
    }

    private boolean isBetter(JsonNode doc1, JsonNode doc2) {
        long v1 = doc1.path("_version").asLong(0);
        long v2 = doc2.path("_version").asLong(0);
        if (v1 > v2) return true;
        if (v1 < v2) return false;
        
        String t1 = doc1.path("_updatedAt").asText("");
        String t2 = doc2.path("_updatedAt").asText("");
        return t1.compareTo(t2) > 0;
    }
}
