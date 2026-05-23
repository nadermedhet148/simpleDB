package jsondb.server;

import jsondb.distributed.handler.GossipHandler;
import jsondb.distributed.membership.GossipMembership;
import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.partition.HintedHandoffStore;
import jsondb.distributed.partition.NodeForwarder;
import jsondb.distributed.partition.PartitionRouter;
import jsondb.distributed.replication.ReplicationCoordinator;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

/**
 * Central request dispatcher.
 *
 * <p>Single-node mode (no gossip/ring): constructed with {@link #RequestRouter(Database)}.
 * Distributed mode: constructed with the full constructor.
 *
 * <p>Routing rules (distributed mode):
 * <ul>
 *   <li>{@code gossipSync} — handled by {@link GossipHandler}, always local.</li>
 *   <li>{@code createCollection} / {@code dropCollection} — execute locally, then broadcast
 *       to all alive peers (fire-and-forget) so every node maintains a full schema registry.</li>
 *   <li>{@code listCollections} — always local.</li>
 *   <li>DML ops — use {@link ReplicationCoordinator} for quorum reads/writes.</li>
 * </ul>
 */
public class RequestRouter {

    private static final Logger     LOG           = Logger.getLogger(RequestRouter.class.getName());
    private static final Set<String> DDL_OPS      = Set.of("createCollection", "dropCollection", "listCollections");
    private static final Set<String> BROADCAST_DDL = Set.of("createCollection", "dropCollection");
    private static final Set<String> WRITE_OPS     = Set.of("insert", "update", "delete");
    private static final Set<String> SYSTEM_OPS    = Set.of("getMetrics");

    private final Database       db;
    private final DDLHandler     ddl;
    private final DMLHandler     dml;
    private final GossipHandler  gossipHandler;   // null in single-node mode
    private final GossipMembership membership;    // null in single-node mode
    private final PartitionRouter  partitionRouter; // null in single-node mode
    private final NodeForwarder    forwarder;       // null in single-node mode
    private final HintedHandoffStore hintStore;     // null in single-node mode
    private final ReplicationCoordinator replication; // null in single-node mode

    /** Bounded executor for fire-and-forget DDL broadcast — must not block client threads. */
    private final ExecutorService broadcastExecutor;

    // ---- Constructors ----

    /** Single-node mode — no clustering. */
    public RequestRouter(Database db) {
        this(db, null, null, null, null, null);
    }

    /** Distributed mode. */
    public RequestRouter(Database db,
                         GossipMembership membership,
                         PartitionRouter partitionRouter,
                         NodeForwarder forwarder,
                         GossipHandler gossipHandler,
                         HintedHandoffStore hintStore) {
        this.db              = db;
        this.ddl             = new DDLHandler(db);
        this.dml             = new DMLHandler(db);
        this.membership      = membership;
        this.partitionRouter = partitionRouter;
        this.forwarder       = forwarder;
        this.gossipHandler   = gossipHandler;
        this.hintStore       = hintStore;
        
        if (partitionRouter != null && hintStore != null) {
            this.replication = new ReplicationCoordinator(partitionRouter, forwarder, hintStore, this.dml, membership);
        } else {
            this.replication = null;
        }

        this.broadcastExecutor = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "ddl-broadcast");
            t.setDaemon(true);
            return t;
        });
    }

    // ---- Dispatch ----

    public Response dispatch(Request request) {
        String op = request.getOp();

        // 1. Gossip — always local, highest priority
        if ("gossipSync".equals(op)) {
            return (gossipHandler != null)
                    ? gossipHandler.handle(request)
                    : Response.ok(request.getRequestId(), null);
        }

        // 2. Single-node mode
        if (partitionRouter == null) {
            return routeLocal(request);
        }

        // 3. DDL broadcast (createCollection / dropCollection)
        if (BROADCAST_DDL.contains(op) && !request.isForwarded()) {
            broadcastDdl(request);      // async, fire-and-forget
            return routeLocal(request); // execute locally and return to client
        }

        // 4. listCollections — always local
        if ("listCollections".equals(op)) {
            return routeLocal(request);
        }

        // 5. System metrics
        if (SYSTEM_OPS.contains(op)) {
            return Response.ok(request.getRequestId(), getAggregatedMetrics());
        }

        // 6. Replicated DML
        if (!request.isForwarded() && replication != null) {
            if (WRITE_OPS.contains(op)) {
                return replication.handleReplicatedWrite(request);
            } else if ("find".equals(op)) {
                return replication.handleReplicatedRead(request);
            }
        }

        return routeLocal(request);
    }

    /** Called by gossip membership when a node transitions to ALIVE. */
    public void onNodeAlive(NodeAddress node) {
        if (replication != null) {
            replication.deliverHints(node);
        }
    }

    /** Returns all system and cluster metrics. */
    public Map<String, Object> getAggregatedMetrics() {
        Map<String, Object> metrics = db.getGlobalMetrics();
        if (membership != null) {
            metrics.put("clusterSize", membership.getAliveNodes().size());
            metrics.put("liveNodes", membership.getAliveNodes().size());
            metrics.put("self", membership.getSelf().id());
        }
        if (hintStore != null) {
            metrics.put("replicationLag", hintStore.getMetrics());
        }
        return metrics;
    }

    // ---- Helpers ----

    private Response routeLocal(Request request) {
        if (DDL_OPS.contains(request.getOp())) return ddl.handle(request);
        return dml.handle(request);
    }

    /**
     * Fans out a DDL request to all alive peers (excluding self) as a forwarded request.
     * Errors are logged but do not affect the client response.
     */
    private void broadcastDdl(Request request) {
        if (membership == null) return;
        Request forwarded = request.asForwarded();
        List<NodeAddress> alive = membership.getAliveNodes();
        String selfId = membership.getSelf().id();
        for (NodeAddress peer : alive) {
            if (!peer.id().equals(selfId)) {
                broadcastExecutor.submit(() -> {
                    try {
                        forwarder.forward(peer, forwarded);
                    } catch (Exception e) {
                        LOG.warning("DDL broadcast to " + peer.id() + " failed: " + e.getMessage());
                    }
                });
            }
        }
    }
}
