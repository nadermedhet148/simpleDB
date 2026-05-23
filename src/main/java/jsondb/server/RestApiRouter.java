package jsondb.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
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
import jsondb.storage.api.StorageException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static io.javalin.apibuilder.ApiBuilder.*;

public class RestApiRouter {
    private static final QueryGenerator queryGenerator = new QueryGenerator();
    private static final DocumentGenerator documentGenerator = new DocumentGenerator();

    public static void mount(Database database, RequestRouter router, GossipMembership membership) {
        get("/metrics", ctx -> getMetrics(ctx, router));

        path("/api", () -> {
            // Collections
            get("/collections", ctx -> listCollections(ctx, database));
            post("/collections", ctx -> createCollection(ctx, database));
            path("/collections/{name}", () -> {
                delete(ctx -> dropCollection(ctx, database));
                get("/schema", ctx -> getCollectionSchema(ctx, database));
                
                // DML
                post("/query", ctx -> queryDocuments(ctx, database));
                post("/documents", ctx -> insertDocument(ctx, database));
                put("/documents", ctx -> updateDocuments(ctx, database));
                delete("/documents", ctx -> deleteDocuments(ctx, database));
            });

            // System
            get("/metrics", ctx -> getMetrics(ctx, router));
            get("/cluster", ctx -> getClusterStatus(ctx, membership));
            post("/generate-query", RestApiRouter::generateQuery);
            post("/generate-document", RestApiRouter::generateDocument);
        });
    }

    private static void getClusterStatus(Context ctx, GossipMembership membership) {
        ctx.json(membership.getClusterState());
    }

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

    private static void listCollections(Context ctx, Database database) {
        ctx.json(database.listCollections());
    }

    private static void createCollection(Context ctx, Database database) throws StorageException {
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        String name = body.get("name").asText();
        boolean strict = body.path("strict").asBoolean(true);
        
        Map<String, FieldDefinition> fields = new HashMap<>();
        JsonNode fieldsNode = body.get("fields");
        if (fieldsNode != null && fieldsNode.isObject()) {
            fieldsNode.fields().forEachRemaining(entry -> {
                JsonNode val = entry.getValue();
                FieldType type = FieldType.valueOf(val.get("type").asText().toUpperCase());
                boolean required = val.path("required").asBoolean(false);
                boolean unique = val.path("unique").asBoolean(false);
                boolean indexed = val.path("indexed").asBoolean(false);
                fields.put(entry.getKey(), new FieldDefinition(type, required, unique, indexed));
            });
        }
        
        CollectionSchema schema = new CollectionSchema(name, fields, strict);
        database.createCollection(name, schema);
        ctx.status(201).json(Map.of("message", "Collection created", "name", name));
    }

    private static void dropCollection(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        database.dropCollection(name);
        ctx.json(Map.of("message", "Collection dropped", "name", name));
    }

    private static void getCollectionSchema(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        CollectionEngine engine = database.getEngine(name);
        ctx.json(engine.getSchema());
    }

    private static void queryDocuments(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        JsonNode query = ctx.bodyAsClass(JsonNode.class);
        CollectionEngine engine = database.getEngine(name);
        List<Document> results = engine.find(query);
        ctx.json(results.stream().map(Document::toJson).collect(Collectors.toList()));
    }

    private static void insertDocument(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        JsonNode doc = ctx.bodyAsClass(JsonNode.class);
        CollectionEngine engine = database.getEngine(name);
        ctx.status(201).json(engine.insert(doc));
    }

    private static void updateDocuments(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        CollectionEngine engine = database.getEngine(name);
        ctx.json(engine.update(body));
    }

    private static void deleteDocuments(Context ctx, Database database) throws StorageException {
        String name = ctx.pathParam("name");
        JsonNode body = ctx.bodyAsClass(JsonNode.class);
        CollectionEngine engine = database.getEngine(name);
        ctx.json(engine.delete(body));
    }

    private static void getMetrics(Context ctx, RequestRouter router) {
        ctx.json(router.getAggregatedMetrics());
    }
}
