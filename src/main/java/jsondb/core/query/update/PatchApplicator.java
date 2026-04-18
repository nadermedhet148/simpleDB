package jsondb.core.query.update;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.Document;

import java.time.Instant;

/**
 * Applies an update patch to a document.
 *
 * Supported operators:
 *   $set   — set fields to given values
 *   $unset — remove listed fields
 *   $inc   — increment a numeric field
 *   $push  — append a value to an array field
 *   $pull  — remove a value from an array field
 */
public class PatchApplicator {

    public Document apply(Document document, JsonNode patch) {
        ObjectNode fields = document.getFields().deepCopy();

        if (patch.has("$set")) {
            patch.get("$set").fields()
                .forEachRemaining(e -> fields.set(e.getKey(), e.getValue()));
        }

        if (patch.has("$unset")) {
            patch.get("$unset").forEach(field -> fields.remove(field.asText()));
        }

        if (patch.has("$inc")) {
            patch.get("$inc").fields().forEachRemaining(e -> {
                JsonNode current = fields.get(e.getKey());
                double currentVal = current != null ? current.asDouble() : 0;
                double delta      = e.getValue().asDouble();
                if (current != null && current.isIntegralNumber()) {
                    fields.put(e.getKey(), (long) (currentVal + delta));
                } else {
                    fields.put(e.getKey(), currentVal + delta);
                }
            });
        }

        if (patch.has("$push")) {
            patch.get("$push").fields().forEachRemaining(e -> {
                JsonNode existing = fields.get(e.getKey());
                ArrayNode arr;
                if (existing == null || !existing.isArray()) {
                    arr = fields.putArray(e.getKey());
                } else {
                    arr = (ArrayNode) existing;
                }
                arr.add(e.getValue());
            });
        }

        if (patch.has("$pull")) {
            patch.get("$pull").fields().forEachRemaining(e -> {
                JsonNode existing = fields.get(e.getKey());
                if (existing != null && existing.isArray()) {
                    ArrayNode newArr = fields.arrayNode();
                    existing.forEach(item -> {
                        if (!item.equals(e.getValue())) newArr.add(item);
                    });
                    fields.set(e.getKey(), newArr);
                }
            });
        }

        // Bump server-managed metadata if not explicitly provided in the patch
        if (!patch.path("$set").has("_updatedAt")) {
            fields.put("_updatedAt", Instant.now().toString());
        }
        if (!patch.path("$inc").has("_version") && !patch.path("$set").has("_version")) {
            fields.put("_version", document.getVersion() + 1);
        }

        return new Document(document.getId(), fields);
    }
}
