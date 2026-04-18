package jsondb.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.engine.CollectionEngine;
import jsondb.core.engine.DeleteResult;
import jsondb.core.engine.InsertResult;
import jsondb.core.engine.UpdateResult;
import jsondb.core.model.Document;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.storage.api.DuplicateKeyException;
import jsondb.storage.api.StorageException;

import java.util.List;

public class DMLHandler {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Database db;

    public DMLHandler(Database db) {
        this.db = db;
    }

    public Response handle(Request request) {
        String collection = request.getCollection();
        if (collection == null || collection.isBlank()) {
            return Response.error(request.getRequestId(), "INVALID_REQUEST",
                "Collection name is required");
        }

        CollectionEngine engine;
        try {
            engine = db.getEngine(collection);
        } catch (StorageException e) {
            return Response.error(request.getRequestId(), "COLLECTION_NOT_FOUND", e.getMessage());
        }

        return switch (request.getOp()) {
            case "insert" -> insert(request, engine);
            case "find"   -> find(request, engine);
            case "update" -> update(request, engine);
            case "delete" -> delete(request, engine);
            default -> Response.error(request.getRequestId(), "UNKNOWN_OP",
                "Unknown DML operation: " + request.getOp());
        };
    }

    private Response insert(Request request, CollectionEngine engine) {
        try {
            InsertResult result = engine.insert(request.getBody().path("document"));
            ObjectNode body = MAPPER.createObjectNode();
            body.put("insertedId", result.getInsertedId());
            return Response.ok(request.getRequestId(), body);
        } catch (DuplicateKeyException e) {
            return Response.error(request.getRequestId(), "DUPLICATE_KEY", e.getMessage());
        } catch (StorageException e) {
            String code = e.getMessage().startsWith("Schema") ? "SCHEMA_VIOLATION" : "STORAGE_ERROR";
            return Response.error(request.getRequestId(), code, e.getMessage());
        }
    }

    private Response find(Request request, CollectionEngine engine) {
        try {
            List<Document> docs = engine.find(request.getBody());
            ArrayNode arr = MAPPER.createArrayNode();
            docs.forEach(d -> arr.add(d.toJson()));

            ObjectNode body = MAPPER.createObjectNode();
            body.set("documents", arr);
            body.put("count", docs.size());
            return Response.ok(request.getRequestId(), body);
        } catch (StorageException e) {
            return Response.error(request.getRequestId(), "STORAGE_ERROR", e.getMessage());
        } catch (IllegalArgumentException e) {
            return Response.error(request.getRequestId(), "INVALID_QUERY", e.getMessage());
        }
    }

    private Response update(Request request, CollectionEngine engine) {
        try {
            UpdateResult result = engine.update(request.getBody());
            ObjectNode body = MAPPER.createObjectNode();
            body.put("matchedCount",  result.getMatchedCount());
            body.put("modifiedCount", result.getModifiedCount());
            return Response.ok(request.getRequestId(), body);
        } catch (StorageException e) {
            String code = e.getMessage().startsWith("Schema") ? "SCHEMA_VIOLATION" : "STORAGE_ERROR";
            return Response.error(request.getRequestId(), code, e.getMessage());
        }
    }

    private Response delete(Request request, CollectionEngine engine) {
        try {
            DeleteResult result = engine.delete(request.getBody());
            ObjectNode body = MAPPER.createObjectNode();
            body.put("deletedCount", result.getDeletedCount());
            return Response.ok(request.getRequestId(), body);
        } catch (StorageException e) {
            return Response.error(request.getRequestId(), "STORAGE_ERROR", e.getMessage());
        }
    }
}
