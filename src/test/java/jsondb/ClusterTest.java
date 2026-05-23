package jsondb;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.distributed.handler.GossipHandler;
import jsondb.distributed.membership.GossipMembership;
import jsondb.distributed.membership.NodeAddress;
import jsondb.distributed.partition.HintedHandoffStore;
import jsondb.distributed.partition.NodeForwarder;
import jsondb.distributed.partition.PartitionRouter;
import jsondb.distributed.ring.ConsistentHashRing;
import jsondb.protocol.wire.WireCodec;
import jsondb.server.Database;
import jsondb.server.RequestRouter;
import jsondb.server.TcpServer;
import jsondb.storage.api.StorageConfig;
import org.junit.jupiter.api.*;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for Phase 3: gossip membership, consistent-hash routing, and request forwarding.
 *
 * Two in-process nodes are started on loopback ports 15020 (node1) and 15021 (node2).
 * Node1 is the seed for node2 so gossip converges within the first heartbeat interval.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ClusterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final int    PORT1    = 15020;
    private static final int    PORT2    = 15021;
    private static final String HOST     = "localhost";
    private static final String NODE1_ID = HOST + ":" + PORT1;
    private static final String NODE2_ID = HOST + ":" + PORT2;

    // Short intervals so tests converge fast
    private static final long GOSSIP_MS  =  100;
    private static final long SUSPECT_MS =  500;
    private static final long DEAD_MS    = 1500;

    private final String DATA1 = System.getProperty("java.io.tmpdir") + "/jsondb-cluster-1-" + UUID.randomUUID();
    private final String DATA2 = System.getProperty("java.io.tmpdir") + "/jsondb-cluster-2-" + UUID.randomUUID();

    private TcpServer        server1, server2;
    private GossipMembership membership1, membership2;
    private Database         db1, db2;

    @BeforeAll
    void startCluster() throws Exception {
        server1   = buildNode(PORT1, NODE1_ID, DATA1);
        server2   = buildNode(PORT2, NODE2_ID, DATA2);

        // Bootstrap node2 with node1 as seed — after both servers are up
        membership2.bootstrap(List.of(NodeAddress.parse(NODE1_ID)));

        // Allow gossip to converge (3 rounds)
        Thread.sleep(GOSSIP_MS * 5);
    }

    @AfterAll
    void stopCluster() throws Exception {
        server1.stop(); membership1.stop(); db1.close();
        server2.stop(); membership2.stop(); db2.close();
        deleteDir(Paths.get(DATA1));
        deleteDir(Paths.get(DATA2));
    }

    // ---- Tests ----

    @Test @Order(1)
    void gossipConverges() throws Exception {
        // Both nodes should see each other as ALIVE after convergence wait
        List<NodeAddress> alive1 = membership1.getAliveNodes();
        List<NodeAddress> alive2 = membership2.getAliveNodes();

        assertTrue(alive1.stream().anyMatch(n -> n.id().equals(NODE2_ID)),
                "node1 should see node2 as ALIVE; alive=" + alive1);
        assertTrue(alive2.stream().anyMatch(n -> n.id().equals(NODE1_ID)),
                "node2 should see node1 as ALIVE; alive=" + alive2);
    }

    @Test @Order(2)
    void createCollectionBroadcastsToAllNodes() throws Exception {
        // Create collection on node1 — DDL should broadcast to node2
        JsonNode resp = sendRequest(PORT1, "createCollection", "broadcast_col",
                schemaBody("broadcast_col"));
        assertEquals("ok", resp.path("status").asText(), resp.toString());

        // Short wait for async broadcast
        Thread.sleep(200);

        // listCollections on node2 should include "broadcast_col"
        JsonNode listResp = sendRequest(PORT2, "listCollections", null, MAPPER.createObjectNode());
        assertEquals("ok", listResp.path("status").asText());
        boolean found = false;
        for (JsonNode col : listResp.path("body").path("collections")) {
            if ("broadcast_col".equals(col.asText())) { found = true; break; }
        }
        assertTrue(found, "broadcast_col should appear in node2 listCollections; resp=" + listResp);
    }

    @Test @Order(3)
    void insertAndFindOnOwningNode() throws Exception {
        // Determine which node owns "ops_col" using the ring
        ConsistentHashRing ring = new ConsistentHashRing();
        ring.addNode(NodeAddress.parse(NODE1_ID));
        ring.addNode(NodeAddress.parse(NODE2_ID));
        NodeAddress owner = ring.getPrimary("ops_col");
        int ownerPort   = owner.port();
        int nonOwnerPort = (ownerPort == PORT1) ? PORT2 : PORT1;

        // Create collection (from owner)
        JsonNode createResp = sendRequest(ownerPort, "createCollection", "ops_col",
                schemaBody("ops_col"));
        assertEquals("ok", createResp.path("status").asText(), createResp.toString());
        Thread.sleep(200); // broadcast

        // Insert from owner
        ObjectNode insertBody = MAPPER.createObjectNode();
        insertBody.set("document", docNode("doc1", "value", "hello"));
        JsonNode ins = sendRequest(ownerPort, "insert", "ops_col", insertBody);
        assertEquals("ok", ins.path("status").asText(), ins.toString());

        // Find from owner
        ObjectNode findBody = MAPPER.createObjectNode();
        findBody.set("filter", MAPPER.createObjectNode());
        JsonNode find = sendRequest(ownerPort, "find", "ops_col", findBody);
        assertEquals("ok", find.path("status").asText());
        assertEquals(1, find.path("body").path("documents").size());

        // Find from non-owner — should be forwarded transparently
        JsonNode findFwd = sendRequest(nonOwnerPort, "find", "ops_col", findBody);
        assertEquals("ok", findFwd.path("status").asText(), "forwarded find should succeed; resp=" + findFwd);
        assertEquals(1, findFwd.path("body").path("documents").size(),
                "forwarded find should return same results");
    }

    @Test @Order(4)
    void insertForwardedToOwner() throws Exception {
        ConsistentHashRing ring = new ConsistentHashRing();
        ring.addNode(NodeAddress.parse(NODE1_ID));
        ring.addNode(NodeAddress.parse(NODE2_ID));
        NodeAddress owner = ring.getPrimary("fwd_col");
        int ownerPort    = owner.port();
        int nonOwnerPort = (ownerPort == PORT1) ? PORT2 : PORT1;

        // Create from owner
        JsonNode cr = sendRequest(ownerPort, "createCollection", "fwd_col", schemaBody("fwd_col"));
        assertEquals("ok", cr.path("status").asText(), cr.toString());
        Thread.sleep(200);

        // Insert from NON-owner — should be forwarded
        ObjectNode insertBody = MAPPER.createObjectNode();
        insertBody.set("document", docNode("fwd1", "key", "val"));
        JsonNode ins = sendRequest(nonOwnerPort, "insert", "fwd_col", insertBody);
        assertEquals("ok", ins.path("status").asText(),
                "insert from non-owner should be forwarded and succeed; resp=" + ins);

        // Find from owner to verify
        ObjectNode findBody = MAPPER.createObjectNode();
        findBody.set("filter", MAPPER.createObjectNode());
        JsonNode find = sendRequest(ownerPort, "find", "fwd_col", findBody);
        assertEquals(1, find.path("body").path("documents").size(),
                "document inserted via forwarding should appear on owning node");
    }

    @Test @Order(5)
    void ringIsConsistentAcrossNodes() {
        // Both nodes compute the same owner for any collection name (deterministic hash)
        ConsistentHashRing localRing = new ConsistentHashRing();
        localRing.addNode(NodeAddress.parse(NODE1_ID));
        localRing.addNode(NodeAddress.parse(NODE2_ID));

        for (String col : List.of("alpha", "beta", "gamma", "delta", "users", "orders")) {
            NodeAddress expected = localRing.getPrimary(col);
            // PartitionRouter on node1 and node2 should agree (they share the same hash function)
            ConsistentHashRing r1 = new ConsistentHashRing();
            r1.addNode(NodeAddress.parse(NODE1_ID)); r1.addNode(NodeAddress.parse(NODE2_ID));
            ConsistentHashRing r2 = new ConsistentHashRing();
            r2.addNode(NodeAddress.parse(NODE2_ID)); r2.addNode(NodeAddress.parse(NODE1_ID));
            assertEquals(r1.getPrimary(col).id(), r2.getPrimary(col).id(),
                    "ring owner for '" + col + "' must be independent of insertion order");
        }
    }

    // ---- Node builder ----

    private TcpServer buildNode(int port, String nodeId, String dataDir) throws Exception {
        StorageConfig    config     = new StorageConfig(dataDir, false);
        Database         db         = new Database(config);
        NodeAddress      self       = NodeAddress.parse(nodeId);
        ConsistentHashRing ring     = new ConsistentHashRing();
        ring.addNode(self);

        GossipMembership membership = new GossipMembership(self, GOSSIP_MS, SUSPECT_MS, DEAD_MS);
        PartitionRouter  partRouter = new PartitionRouter(ring, self);
        NodeForwarder    forwarder  = new NodeForwarder();
        GossipHandler    gossipH    = new GossipHandler(membership);

        membership.addListener(new GossipMembership.MembershipListener() {
            @Override public void onNodeAlive(NodeAddress node)   { ring.addNode(node); }
            @Override public void onNodeSuspect(NodeAddress node) { /* keep */ }
            @Override public void onNodeDead(NodeAddress node)    { ring.removeNode(node); }
        });

        HintedHandoffStore hintStore = new HintedHandoffStore(dataDir);
        RequestRouter router = new RequestRouter(db, membership, partRouter, forwarder, gossipH, hintStore);
        TcpServer     server = new TcpServer(port, 4, router);
        server.start();
        membership.start();

        // Store references for teardown and assertions
        if (port == PORT1) { db1 = db; membership1 = membership; }
        else               { db2 = db; membership2 = membership; }

        Thread.sleep(50); // give server time to accept
        return server;
    }

    // ---- Wire helpers ----

    private JsonNode sendRequest(int port, String op, String collection, ObjectNode body)
            throws Exception {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("requestId", UUID.randomUUID().toString());
        req.put("op", op);
        if (collection != null) req.put("collection", collection);
        else                    req.putNull("collection");
        req.set("body", body);

        try (Socket sock = new Socket(HOST, port)) {
            sock.setSoTimeout(5000);
            byte[] payload = req.toString().getBytes(StandardCharsets.UTF_8);
            WireCodec.writePayload(sock.getOutputStream(), payload);
            byte[] resp = WireCodec.readPayload(sock.getInputStream());
            return MAPPER.readTree(new String(resp, StandardCharsets.UTF_8));
        }
    }

    private ObjectNode schemaBody(String collection) {
        ObjectNode body   = MAPPER.createObjectNode();
        ObjectNode schema = body.putObject("schema");
        schema.put("strict", false);
        ObjectNode fields = schema.putObject("fields");
        ObjectNode idFld  = fields.putObject("id");
        idFld.put("type", "string"); idFld.put("required", true); idFld.put("unique", true);
        return body;
    }

    private ObjectNode docNode(String id, String... kvPairs) {
        ObjectNode doc = MAPPER.createObjectNode();
        doc.put("id", id);
        for (int i = 0; i + 1 < kvPairs.length; i += 2) doc.put(kvPairs[i], kvPairs[i + 1]);
        return doc;
    }

    // ---- Cleanup ----

    private static void deleteDir(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        Files.walkFileTree(dir, new SimpleFileVisitor<>() {
            public FileVisitResult visitFile(Path f, BasicFileAttributes a) throws IOException {
                Files.delete(f); return FileVisitResult.CONTINUE;
            }
            public FileVisitResult postVisitDirectory(Path d, IOException e) throws IOException {
                Files.delete(d); return FileVisitResult.CONTINUE;
            }
        });
    }
}
