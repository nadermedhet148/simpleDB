package jsondb.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.CollectionSchema;
import jsondb.core.model.FieldDefinition;
import jsondb.core.model.FieldType;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.storage.api.StorageException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

public class DDLHandler {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Database db;

    public DDLHandler(Database db) {
        this.db = db;
    }

    public Response handle(Request request) {
        return switch (request.getOp()) {
            case "createCollection" -> createCollection(request);
            case "dropCollection"   -> dropCollection(request);
            case "listCollections"  -> listCollections(request);
            default -> Response.error(request.getRequestId(), "UNKNOWN_OP",
                "Unknown DDL operation: " + request.getOp());
        };
    }

    private Response createCollection(Request request) {
        String collection = request.getCollection();
        if (collection == null || collection.isBlank()) {
            return Response.error(request.getRequestId(), "INVALID_REQUEST",
                "Collection name is required");
        }

        JsonNode body       = request.getBody();
        JsonNode schemaNode = body.path("schema");

        CollectionSchema schema;
        try {
            schema = parseSchema(collection, schemaNode);
        } catch (IllegalArgumentException e) {
            return Response.error(request.getRequestId(), "INVALID_REQUEST", e.getMessage());
        }

        try {
            db.createCollection(collection, schema);
        } catch (StorageException e) {
            String code = e.getMessage().contains("already exists") ? "COLLECTION_EXISTS" : "STORAGE_ERROR";
            return Response.error(request.getRequestId(), code, e.getMessage());
        }

        ObjectNode result = MAPPER.createObjectNode();
        result.put("collection", collection);
        result.put("created", true);
        return Response.ok(request.getRequestId(), result);
    }

    private Response dropCollection(Request request) {
        String collection = request.getCollection();
        if (collection == null || collection.isBlank()) {
            return Response.error(request.getRequestId(), "INVALID_REQUEST",
                "Collection name is required");
        }
        try {
            db.dropCollection(collection);
        } catch (StorageException e) {
            String code = e.getMessage().contains("not found") ? "COLLECTION_NOT_FOUND" : "STORAGE_ERROR";
            return Response.error(request.getRequestId(), code, e.getMessage());
        }

        ObjectNode result = MAPPER.createObjectNode();
        result.put("collection", collection);
        result.put("dropped", true);
        return Response.ok(request.getRequestId(), result);
    }

    private Response listCollections(Request request) {
        Set<String> names = db.listCollections();
        ArrayNode   arr   = MAPPER.createArrayNode();
        names.forEach(arr::add);

        ObjectNode result = MAPPER.createObjectNode();
        result.set("collections", arr);
        result.put("count", names.size());
        return Response.ok(request.getRequestId(), result);
    }

    // ---- Schema parsing ----

    private CollectionSchema parseSchema(String collection, JsonNode schemaNode) {
        boolean strict = schemaNode.path("strict").asBoolean(false);
        Map<String, FieldDefinition> fields = new LinkedHashMap<>();

        JsonNode fieldsNode = schemaNode.path("fields");
        if (!fieldsNode.isMissingNode()) {
            fieldsNode.fields().forEachRemaining(entry -> {
                String  name  = entry.getKey();
                JsonNode def  = entry.getValue();
                String  typeStr = def.path("type").asText("string").toUpperCase();
                FieldType type;
                try {
                    type = FieldType.valueOf(typeStr);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Unknown field type '" + typeStr + "' for field '" + name + "'");
                }
                boolean req  = def.path("required").asBoolean(false);
                boolean uniq = def.path("unique").asBoolean(false);
                boolean idx  = def.path("indexed").asBoolean(false);
                fields.put(name, new FieldDefinition(type, req, uniq, idx));
            });
        }

        return new CollectionSchema(collection, fields, strict);
    }
}
