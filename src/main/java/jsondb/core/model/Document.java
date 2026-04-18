package jsondb.core.model;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Instant;

/**
 * A document is the basic unit of storage — a JSON object with a mandatory top-level "id" field.
 * Server-managed metadata fields are prefixed with "_" (_version, _updatedAt).
 */
public class Document {
    private final String id;
    private final ObjectNode fields;

    public Document(String id, ObjectNode fields) {
        this.id = id;
        this.fields = fields;
    }

    public String getId()         { return id; }
    public ObjectNode getFields() { return fields; }

    public static Document fromJson(JsonNode node) {
        if (!node.has("id")) {
            throw new IllegalArgumentException("Document must have a top-level 'id' field");
        }
        return new Document(node.get("id").asText(), (ObjectNode) node.deepCopy());
    }

    public JsonNode toJson() { return fields; }

    /**
     * Retrieve a field value by dot-notation path (e.g. "address.city").
     * Returns null if the path does not exist.
     */
    public JsonNode get(String fieldPath) {
        String[] parts = fieldPath.split("\\.");
        JsonNode current = fields;
        for (String part : parts) {
            if (current == null || !current.isObject()) return null;
            current = current.get(part);
        }
        return current;
    }

    public long getVersion() {
        JsonNode v = fields.get("_version");
        return v != null ? v.asLong(1) : 1;
    }

    public Instant getUpdatedAt() {
        JsonNode ts = fields.get("_updatedAt");
        return ts != null ? Instant.parse(ts.asText()) : Instant.EPOCH;
    }

    @Override
    public String toString() {
        return "Document{id='" + id + "', fields=" + fields + "}";
    }
}
