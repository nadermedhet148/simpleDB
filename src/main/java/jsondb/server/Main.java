package jsondb.server;

import jsondb.distributed.handler.GossipHandler;
import jsondb.distributed.membership.GossipMembership;
import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.partition.HintedHandoffStore;
import jsondb.distributed.partition.NodeForwarder;
import jsondb.distributed.partition.PartitionRouter;
import jsondb.distributed.ring.ConsistentHashRing;
import jsondb.storage.api.StorageConfig;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Entry point for the JsonDB server.
 *
 * Usage:
 *   java -jar jsondb.jar [options]
 *
 * Options:
 *   --port          <port>           TCP port to listen on           (default: 5001)
 *   --http-port     <port>           HTTP port for Web UI            (default: 8080)
 *   --data-dir      <path>           Data directory                  (default: ./data)
 *   --threads       <n>              Thread pool size                (default: 32)
 *   --storage       disk|sqlite      Storage backend                 (default: disk)
 *   --node-id       <host:port>      Self address (defaults to localhost:<port>)
 *   --seeds         <h:p,h:p,...>    Comma-separated seed node addresses
 *   --gossip-ms     <ms>             Gossip heartbeat interval       (default: 1000)
 *   --suspect-ms    <ms>             Suspect threshold               (default: 5000)
 *   --dead-ms       <ms>             Dead threshold                  (default: 15000)
 */
public class Main {
    private static final Logger LOG = Logger.getLogger(Main.class.getName());

    public static void main(String[] args) throws IOException {
        int    port             = 5001;
        int    httpPort         = 8080;
        String dataDir          = "./data";
        int    threadCount      = 32;
        String storageType      = "disk";
        String nodeId           = null;   // resolved after port is known
        String seedsArg         = null;
        long   gossipIntervalMs = 1_000;
        long   suspectMs        = 5_000;
        long   deadMs           = 15_000;

        for (int i = 0; i < args.length - 1; i++) {
            switch (args[i]) {
                case "--port"       -> port            = Integer.parseInt(args[i + 1]);
                case "--http-port"  -> httpPort        = Integer.parseInt(args[i + 1]);
                case "--data-dir"   -> dataDir         = args[i + 1];
                case "--threads"    -> threadCount     = Integer.parseInt(args[i + 1]);
                case "--storage"    -> storageType     = args[i + 1];
                case "--node-id"    -> nodeId          = args[i + 1];
                case "--seeds"      -> seedsArg        = args[i + 1];
                case "--gossip-ms"  -> gossipIntervalMs = Long.parseLong(args[i + 1]);
                case "--suspect-ms" -> suspectMs       = Long.parseLong(args[i + 1]);
                case "--dead-ms"    -> deadMs          = Long.parseLong(args[i + 1]);
            }
        }

        if (nodeId == null) nodeId = "localhost:" + port;

        StorageConfig config   = new StorageConfig(storageType, dataDir, true);
        Database      database = new Database(config);

        LOG.info("Loading existing collections from: " + dataDir);
        database.loadExisting();

        // Build distributed layer (always; ring is empty = single-node until seeds join)
        NodeAddress        self       = NodeAddress.parse(nodeId);
        ConsistentHashRing ring       = new ConsistentHashRing();
        ring.addNode(self);

        GossipMembership membership = new GossipMembership(self, gossipIntervalMs, suspectMs, deadMs);
        PartitionRouter  partRouter = new PartitionRouter(ring, self);
        NodeForwarder    forwarder  = new NodeForwarder();
        GossipHandler    gossipH    = new GossipHandler(membership);
        HintedHandoffStore hintStore = new HintedHandoffStore(dataDir);

        RequestRouter router = new RequestRouter(database, membership, partRouter, forwarder, gossipH, hintStore);

        // Wire ring updates and hint delivery to gossip membership events
        membership.addListener(new GossipMembership.MembershipListener() {
            @Override public void onNodeAlive(NodeAddress node) {
                ring.addNode(node);
                LOG.info("Ring: added " + node.id());
                router.onNodeAlive(node); // trigger hint delivery
            }

            @Override public void onNodeSuspect(NodeAddress node) { /* keep in ring */ }
            @Override public void onNodeDead(NodeAddress node) {
                ring.removeNode(node);
                LOG.info("Ring: removed " + node.id());
            }
        });

        TcpServer     server = new TcpServer(port, threadCount, router);
        HttpServer    httpServer = new HttpServer(httpPort, database, router, membership);

        // Bootstrap with seeds (before starting gossip loop so we can receive responses)
        if (seedsArg != null && !seedsArg.isBlank()) {
            List<NodeAddress> seeds = Arrays.stream(seedsArg.split(","))
                    .map(String::trim).filter(s -> !s.isEmpty())
                    .map(NodeAddress::parse)
                    .collect(Collectors.toList());
            LOG.info("Bootstrapping with seeds: " + seeds);
            server.start();          // must be up to receive gossip from seeds
            httpServer.start();
            membership.bootstrap(seeds);
            membership.start();
        } else {
            // Single-node or seeds provided later via gossip
            membership.start();
            server.start();
            httpServer.start();
        }

        // Graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutdown signal received");
            server.stop();
            httpServer.stop();
            membership.stop();
            database.close();
        }, "jsondb-shutdown"));
    }
}
