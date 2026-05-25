package jsondb.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.javalin.apibuilder.ApiBuilder;
import io.javalin.http.Context;
import io.javalin.json.JavalinJackson;
import jsondb.core.engine.CollectionEngine;
import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.core.model.FieldDefinition;
import jsondb.core.model.FieldType;
import jsondb.core.query.generator.DocumentGenerator;
import jsondb.core.query.generator.QueryGenerator;
import jsondb.distributed.membership.GossipMembership;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.storage.api.StorageException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static io.javalin.apibuilder.ApiBuilder.*;

/**
 * Maps the HTTP REST API surface to internal {@link RequestRouter} dispatches.
 *
 * <p><b>Phase 5 routing:</b> Every DML and DDL call is funnelled through
 * {@link RequestRouter#dispatch(Request)} so that the distributed layer
 * (consistent-hash partitioning, quorum replication, scatter-gather, DDL broadcast)
 * applies equally to HTTP clients and TCP clients.
 */
public class RestApiRouter {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final QueryGenerator queryGenerator = new QueryGenerator();
    private static final DocumentGenerator documentGenerator = new DocumentGenerator();

    public static void mount(Database database, RequestRouter router, GossipMembership membership) {
        get("/metrics", ctx -> getMetrics(ctx, router));

        path("/api", () -> {
            // Collections (DDL — routed through RequestRouter so broadcast fires)
            get("/collections",        ctx -> listCollections(ctx, router));
            post("/collections",       ctx -> createCollection(ctx, router));
            path("/collections/{name}", () -> {
                delete(ctx -> dropCollection(ctx, router));
                get("/schema", ctx -> getCollectionSchema(ctx, database));

                // DML — routed through RequestRouter for doc-level partitioning
                post("/query",     ctx -> queryDocuments(ctx, router));
                post("/documents", ctx -> insertDocument(ctx, router));
                put("/documents",  ctx -> updateDocuments(ctx, router));
                delete("/documents", ctx -> deleteDocuments(ctx, router));
            });

            // System
            get("/metrics",  ctx -> getMetrics(ctx, router));
            get("/cluster",  ctx -> getClusterStatus(ctx, membership));
            post("/generate-query",    RestApiRouter::generateQuery);
            post("/generate-document", RestApiRouter::generateDocument);
        });
    }

    // ── DDL ──────────────────────────────────────────────────────────────────

    private static void listCollections(Context ctx, RequestRouter router) {
        Request req = new Request(uuid(), "listCollections", null, MAPPER.createObjectNode());
        dispatchAndRespond(ctx, router, req, 200);
    }

    private static void createCollection(Context ctx, RequestRouter router) {
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        String name   = body.path("name").asText();
        if (name.isBlank()) { ctx.status(400).json(error("INVALID_REQUEST", "Collection name is required")); return; }

        // Translate HTTP body → internal DDLHandler format: {schema: {strict, fields}}
        ObjectNode schemaBody   = MAPPER.createObjectNode();
        ObjectNode schemaInner  = schemaBody.putObject("schema");
        schemaInner.put("strict", body.path("strict").asBoolean(false));
        JsonNode fields = body.get("fields");
        if (fields != null) schemaInner.set("fields", fields);

        Request req = new Request(uuid(), "createCollection", name, schemaBody);
        dispatchAndRespond(ctx, router, req, 201);
    }

    private static void dropCollection(Context ctx, RequestRouter router) {
        String name = ctx.pathParam("name");
        Request req = new Request(uuid(), "dropCollection", name, MAPPER.createObjectNode());
        dispatchAndRespond(ctx, router, req, 200);
    }

    // ── DML ──────────────────────────────────────────────────────────────────

    /**
     * POST /api/collections/{name}/query
     * Body: {"filter": {...}, "limit": N, "skip": N, "sort": {...}}
     */
    private static void queryDocuments(Context ctx, RequestRouter router) {
        String name    = ctx.pathParam("name");
        JsonNode query = ctx.bodyAsClass(JsonNode.class);
        Request req = new Request(uuid(), "find", name, query);
        dispatchAndRespond(ctx, router, req, 200);
    }

    /**
     * POST /api/collections/{name}/documents
     * Body: the raw document JSON (e.g. {"id": "...", "name": "Alice", ...})
     */
    private static void insertDocument(Context ctx, RequestRouter router) {
        String name   = ctx.pathParam("name");
        JsonNode doc  = ctx.bodyAsClass(JsonNode.class);

        // DMLHandler expects {"document": <doc>}
        ObjectNode body = MAPPER.createObjectNode();
        body.set("document", doc);

        Request req = new Request(uuid(), "insert", name, body);
        dispatchAndRespond(ctx, router, req, 201);
    }

    /**
     * PUT /api/collections/{name}/documents
     * Body: {"filter": {...}, "patch": {"$set": {...}, "$inc": {...}}, "multi": bool}
     */
    private static void updateDocuments(Context ctx, RequestRouter router) {
        String name   = ctx.pathParam("name");
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        Request req = new Request(uuid(), "update", name, body);
        dispatchAndRespond(ctx, router, req, 200);
    }

    /**
     * DELETE /api/collections/{name}/documents
     * Body: {"filter": {...}, "multi": bool}
     */
    private static void deleteDocuments(Context ctx, RequestRouter router) {
        String name   = ctx.pathParam("name");
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        Request req = new Request(uuid(), "delete", name, body);
        dispatchAndRespond(ctx, router, req, 200);
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    /**
     * Dispatches a request through the router and writes the HTTP response.
     * On success: status {@code successStatus} + response body.
     * On error:  appropriate 4xx/5xx + {"error": code, "message": msg}.
     */
    private static void dispatchAndRespond(Context ctx, RequestRouter router,
                                           Request req, int successStatus) {
        Response resp    = router.dispatch(req);
        Response decoded = resp.decoded();
        if (decoded.isOk()) {
            ctx.status(successStatus);
            if (decoded.getBody() != null) ctx.json(decoded.getBody());
        } else {
            ctx.status(httpStatus(decoded.getErrorCode()))
               .json(error(decoded.getErrorCode(), decoded.getErrorMessage()));
        }
    }

    /** Maps internal error codes to HTTP status codes. */
    private static int httpStatus(String code) {
        if (code == null) return 500;
        return switch (code) {
            case "COLLECTION_NOT_FOUND" -> 404;
            case "COLLECTION_EXISTS"    -> 409;
            case "DUPLICATE_KEY",
                 "SCHEMA_VIOLATION",
                 "INVALID_REQUEST",
                 "INVALID_QUERY"        -> 400;
            case "QUORUM_FAILED",
                 "NODE_UNAVAILABLE"     -> 503;
            default                     -> 500;
        };
    }

    private static Map<String, String> error(String code, String message) {
        return Map.of("error", code != null ? code : "UNKNOWN", "message", message != null ? message : "");
    }

    private static String uuid() {
        return UUID.randomUUID().toString();
    }

    // ── Schema endpoint (read-only, local) ───────────────────────────────────

    private static void getCollectionSchema(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        CollectionEngine engine = database.getEngine(name);
        ctx.json(engine.getSchema());
    }

    // ── Cluster / metrics ─────────────────────────────────────────────────────

    private static void getClusterStatus(Context ctx, GossipMembership membership) {
        ctx.json(membership.getClusterState());
    }

    private static void getMetrics(Context ctx, RequestRouter router) {
        ctx.json(router.getAggregatedMetrics());
    }

    // ── AI generation endpoints (unchanged) ──────────────────────────────────

    private static void generateDocument(Context ctx) {
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        String prompt = body.path("prompt").asText("");
        ctx.json(documentGenerator.generate(prompt));
    }

    private static void generateQuery(Context ctx) {
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        String prompt = body.path("prompt").asText("");
        ctx.json(queryGenerator.generate(prompt));
    }
}
