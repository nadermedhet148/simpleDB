package jsondb;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Shared end-to-end integration tests.
 * Subclasses provide the storage config (disk or sqlite).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
abstract class AbstractIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    protected final String DATA_DIR =
            System.getProperty("java.io.tmpdir") + "/jsondb-test-" + UUID.randomUUID();

    private TcpServer server;
    private Database  database;

    /** Subclasses return the StorageConfig to use. */
    abstract StorageConfig storageConfig();

    /** Subclasses return a unique port so parallel test classes don't collide. */
    abstract int port();

    @BeforeAll
    void startServer() throws Exception {
        database = new Database(storageConfig());
        RequestRouter router = new RequestRouter(database);
        server = new TcpServer(port(), 4, router);
        server.start();
        Thread.sleep(100);
    }

    @AfterAll
    void stopServer() throws Exception {
        server.stop();
        database.close();
        deleteDir(Paths.get(DATA_DIR));
    }

    // ---- DDL tests ----

    @Test @Order(1)
    void createCollection() throws Exception {
        ObjectNode r = req("createCollection", "users");
        ObjectNode schema = MAPPER.createObjectNode();
        ObjectNode fields = schema.putObject("fields");

        ObjectNode id = fields.putObject("id");
        id.put("type", "string"); id.put("required", true); id.put("unique", true);

        ObjectNode email = fields.putObject("email");
        email.put("type", "string"); email.put("required", true); email.put("unique", true);

        ObjectNode age = fields.putObject("age");
        age.put("type", "integer"); age.put("required", false); age.put("unique", false);

        schema.put("strict", false);
        ((ObjectNode) r.get("body")).set("schema", schema);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText(), resp.toPrettyString());
        assertTrue(resp.get("body").get("created").asBoolean());
    }

    @Test @Order(2)
    void createDuplicateCollectionFails() throws Exception {
        ObjectNode r = req("createCollection", "users");
        ((ObjectNode) r.get("body")).putObject("schema").put("strict", false);
        JsonNode resp = send(r);
        assertEquals("error", resp.get("status").asText());
        assertEquals("COLLECTION_EXISTS", resp.get("error").get("code").asText());
    }

    // ---- DML — insert ----

    @Test @Order(3)
    void insertDocument() throws Exception {
        ObjectNode r   = req("insert", "users");
        ObjectNode doc = ((ObjectNode) r.get("body")).putObject("document");
        doc.put("id", "u1"); doc.put("email", "alice@example.com"); doc.put("age", 30);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText(), resp.toPrettyString());
        assertEquals("u1", resp.get("body").get("insertedId").asText());
    }

    @Test @Order(4)
    void insertDuplicateFails() throws Exception {
        ObjectNode r   = req("insert", "users");
        ObjectNode doc = ((ObjectNode) r.get("body")).putObject("document");
        doc.put("id", "u1"); doc.put("email", "other@example.com");

        JsonNode resp = send(r);
        assertEquals("error", resp.get("status").asText());
        assertEquals("DUPLICATE_KEY", resp.get("error").get("code").asText());
    }

    @Test @Order(5)
    void insertMissingRequiredFieldFails() throws Exception {
        ObjectNode r   = req("insert", "users");
        ObjectNode doc = ((ObjectNode) r.get("body")).putObject("document");
        doc.put("id", "u99");   // email is required but absent

        JsonNode resp = send(r);
        assertEquals("error", resp.get("status").asText());
        assertEquals("SCHEMA_VIOLATION", resp.get("error").get("code").asText());
    }

    // ---- DML — find ----

    @Test @Order(6)
    void findAll() throws Exception {
        ObjectNode ins = req("insert", "users");
        ObjectNode doc = ((ObjectNode) ins.get("body")).putObject("document");
        doc.put("id", "u2"); doc.put("email", "bob@example.com"); doc.put("age", 25);
        send(ins);

        JsonNode resp = send(req("find", "users"));
        assertEquals("ok", resp.get("status").asText());
        assertEquals(2, resp.get("body").get("count").asInt());
    }

    @Test @Order(7)
    void findWithEqFilter() throws Exception {
        ObjectNode r = req("find", "users");
        ((ObjectNode) r.get("body")).putObject("filter").put("id", "u1");

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText());
        assertEquals(1, resp.get("body").get("count").asInt());
        assertEquals("u1", resp.get("body").get("documents").get(0).get("id").asText());
    }

    @Test @Order(8)
    void findWithGteFilter() throws Exception {
        ObjectNode r = req("find", "users");
        ((ObjectNode) r.get("body")).putObject("filter").putObject("age").put("$gte", 30);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText());
        assertEquals(1, resp.get("body").get("count").asInt());
    }

    @Test @Order(9)
    void findWithSortAndLimit() throws Exception {
        ObjectNode r    = req("find", "users");
        ObjectNode body = (ObjectNode) r.get("body");
        body.putObject("sort").put("field", "age").put("direction", "asc");
        body.put("limit", 1);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText());
        assertEquals(1, resp.get("body").get("count").asInt());
        assertEquals("u2", resp.get("body").get("documents").get(0).get("id").asText());
    }

    // ---- DML — update ----

    @Test @Order(10)
    void updateDocument() throws Exception {
        ObjectNode r    = req("update", "users");
        ObjectNode body = (ObjectNode) r.get("body");
        body.putObject("filter").put("id", "u1");
        body.putObject("patch").putObject("$set").put("age", 31);
        body.put("multi", false);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText(), resp.toPrettyString());
        assertEquals(1, resp.get("body").get("modifiedCount").asInt());

        ObjectNode find = req("find", "users");
        ((ObjectNode) find.get("body")).putObject("filter").put("id", "u1");
        JsonNode findResp = send(find);
        assertEquals(31, findResp.get("body").get("documents").get(0).get("age").asInt());
    }

    @Test @Order(11)
    void updateWithIncOperator() throws Exception {
        ObjectNode r    = req("update", "users");
        ObjectNode body = (ObjectNode) r.get("body");
        body.putObject("filter").put("id", "u1");
        body.putObject("patch").putObject("$inc").put("age", 1);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText());

        ObjectNode find = req("find", "users");
        ((ObjectNode) find.get("body")).putObject("filter").put("id", "u1");
        JsonNode findResp = send(find);
        assertEquals(32, findResp.get("body").get("documents").get(0).get("age").asInt());
    }

    // ---- DML — delete ----

    @Test @Order(12)
    void deleteDocument() throws Exception {
        ObjectNode r    = req("delete", "users");
        ObjectNode body = (ObjectNode) r.get("body");
        body.putObject("filter").put("id", "u2");
        body.put("multi", false);

        JsonNode resp = send(r);
        assertEquals("ok", resp.get("status").asText());
        assertEquals(1, resp.get("body").get("deletedCount").asInt());

        assertEquals(1, send(req("find", "users")).get("body").get("count").asInt());
    }

    @Test @Order(13)
    void dropCollection() throws Exception {
        JsonNode resp = send(req("dropCollection", "users"));
        assertEquals("ok", resp.get("status").asText());

        ObjectNode ins = req("insert", "users");
        ((ObjectNode) ins.get("body")).putObject("document").put("id", "x1").put("email", "x@x.com");
        JsonNode after = send(ins);
        assertEquals("error", after.get("status").asText());
        assertEquals("COLLECTION_NOT_FOUND", after.get("error").get("code").asText());
    }

    // ---- helpers ----

    private JsonNode send(ObjectNode request) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port())) {
            socket.setSoTimeout(3000);
            byte[] payload = request.toString().getBytes(StandardCharsets.UTF_8);
            WireCodec.writePayload(socket.getOutputStream(), payload);
            byte[] responseBytes = WireCodec.readPayload(socket.getInputStream());
            return MAPPER.readTree(new String(responseBytes, StandardCharsets.UTF_8));
        }
    }

    private ObjectNode req(String op, String collection) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("requestId", UUID.randomUUID().toString());
        node.put("op", op);
        if (collection != null) node.put("collection", collection);
        node.set("body", MAPPER.createObjectNode());
        return node;
    }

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
