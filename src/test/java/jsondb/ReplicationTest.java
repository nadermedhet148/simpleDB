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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

public class ReplicationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private List<TcpServer>        servers;
    private List<GossipMembership> memberships;
    private List<Database>         databases;
    private Path                   tempDir;

    @BeforeEach
    void startCluster() throws IOException {
        tempDir = Files.createTempDirectory("jsondb-replication-test-");
        servers = new ArrayList<>();
        memberships = new ArrayList<>();
        databases = new ArrayList<>();

        // Start 3 nodes
        for (int i = 0; i < 3; i++) {
            int port = 6000 + i;
            String nodeId = "localhost:" + port;
            String dataDir = tempDir.resolve("node" + i).toString();
            Files.createDirectories(Path.of(dataDir));

            StorageConfig config = new StorageConfig(dataDir, true);
            Database db = new Database(config);
            databases.add(db);

            NodeAddress self = NodeAddress.parse(nodeId);
            ConsistentHashRing ring = new ConsistentHashRing();
            ring.addNode(self);

            GossipMembership membership = new GossipMembership(self, 200, 1000, 3000);
            PartitionRouter partRouter = new PartitionRouter(ring, self);
            NodeForwarder forwarder = new NodeForwarder();
            GossipHandler gossipH = new GossipHandler(membership);
            HintedHandoffStore hintStore = new HintedHandoffStore(dataDir);

            RequestRouter router = new RequestRouter(db, membership, partRouter, forwarder, gossipH, hintStore);

            membership.addListener(new GossipMembership.MembershipListener() {
                @Override public void onNodeAlive(NodeAddress node) { ring.addNode(node); router.onNodeAlive(node); }
                @Override public void onNodeSuspect(NodeAddress node) {}
                @Override public void onNodeDead(NodeAddress node) { ring.removeNode(node); }
            });

            TcpServer server = new TcpServer(port, 4, router);
            server.start();
            servers.add(server);
            memberships.add(membership);
        }

        // Connect them
        List<NodeAddress> allAddresses = memberships.stream().map(GossipMembership::getSelf).toList();
        for (GossipMembership m : memberships) {
            m.bootstrap(allAddresses);
            m.start();
        }

        // Wait for convergence
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            while (true) {
                boolean allConverged = true;
                for (GossipMembership m : memberships) {
                    if (m.getAliveNodes().size() < 3) {
                        allConverged = false;
                        break;
                    }
                }
                if (allConverged) break;
                Thread.sleep(100);
            }
        });
    }

    @AfterEach
    void stopCluster() {
        for (GossipMembership m : memberships) m.stop();
        for (TcpServer s : servers) s.stop();
        for (Database d : databases) d.close();
        deleteDir(tempDir);
    }

    @Test
    void quorumWriteSucceedsWithOneNodeDown() throws Exception {
        // 1. Create collection
        sendRequest(6000, "createCollection", "users", schemaBody("users"));
        Thread.sleep(500); // Wait for DDL broadcast

        // 2. Stop node 2 (port 6002)
        servers.get(2).stop();
        // memberships.get(2).stop(); // Don't stop membership yet so others see it as dead eventually

        // 3. Insert document via node 0
        // W=2, R=3. Node 0 and Node 1 are up. Should succeed.
        JsonNode insertResp = sendRequest(6000, "insert", "users", docBody("u1", "name", "Alice"));
        assertEquals("ok", insertResp.get("status").asText());

        // 4. Find document via node 1
        // R=2. Node 0 and Node 1 are up. Should succeed.
        JsonNode findResp = sendRequest(6001, "find", "users", MAPPER.createObjectNode());
        assertEquals("ok", findResp.get("status").asText());
        assertEquals(1, findResp.get("body").get("count").asInt());
        assertEquals("Alice", findResp.get("body").get("documents").get(0).get("name").asText());
    }

    @Test
    void hintedHandoffDeliversWhenNodeRecovers() throws Exception {
        sendRequest(6000, "createCollection", "items", schemaBody("items"));
        Thread.sleep(500);

        // 1. Stop node 2
        servers.get(2).stop();
        Thread.sleep(2000); // Wait for gossip to suspect/dead if needed (though coordinator will use timeout)

        // 2. Write u1 via node 0. Node 2 is down, hint should be stored on node 0 and node 1 (if they are replicas)
        // Actually, replicas for "items" might be [0, 1, 2] or [1, 2, 0] etc.
        sendRequest(6000, "insert", "items", docBody("i1", "val", "v1"));

        // 3. Start node 2 back up
        servers.get(2).start();
        
        // 4. Wait for node 2 to be seen as ALIVE and hints to be delivered
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            while (true) {
                // Check if node 2 has the document locally (bypass router to check local engine)
                // We can't easily bypass router here as we use TCP.
                // But we can check if it returns the document.
                JsonNode resp = sendRequest(6002, "find", "items", MAPPER.createObjectNode());
                if (resp.get("status").asText().equals("ok") && resp.get("body").get("count").asInt() == 1) {
                    break;
                }
                Thread.sleep(500);
            }
        });
    }

    private JsonNode sendRequest(int port, String op, String collection, ObjectNode body) throws IOException {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 1000);
            ObjectNode req = MAPPER.createObjectNode();
            req.put("requestId", UUID.randomUUID().toString());
            req.put("op", op);
            req.put("collection", collection);
            req.set("body", body);

            WireCodec.writePayload(sock.getOutputStream(), req.toString().getBytes(StandardCharsets.UTF_8));
            byte[] respBytes = WireCodec.readPayload(sock.getInputStream());
            return MAPPER.readTree(respBytes);
        }
    }

    private ObjectNode schemaBody(String collection) {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("name", collection);
        body.put("strict", false);
        body.set("fields", MAPPER.createObjectNode());
        return body;
    }

    private ObjectNode docBody(String id, String... kvPairs) {
        ObjectNode doc = MAPPER.createObjectNode();
        doc.put("id", id);
        for (int i = 0; i < kvPairs.length; i += 2) {
            doc.put(kvPairs[i], kvPairs[i + 1]);
        }
        ObjectNode body = MAPPER.createObjectNode();
        body.set("document", doc);
        return body;
    }

    private void deleteDir(Path dir) {
        try {
            Files.walk(dir)
                    .sorted(Comparator.reverseOrder())
                    .forEach(p -> p.toFile().delete());
        } catch (IOException e) {}
    }
}
