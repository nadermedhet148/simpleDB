package jsondb.core.schema;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.CollectionSchema;
import jsondb.core.model.Document;
import jsondb.core.model.FieldType;

import java.util.ArrayList;
import java.util.List;

public class SchemaValidator {

    public ValidationResult validate(Document doc, CollectionSchema schema) {
        List<String> errors = new ArrayList<>();

        // Check declared fields: required presence and type correctness
        schema.getFields().forEach((fieldName, def) -> {
            JsonNode value = doc.get(fieldName);
            boolean missing = value == null || value.isNull();

            if (def.isRequired() && missing) {
                errors.add("Field '" + fieldName + "' is required");
            } else if (!missing) {
                validateType(fieldName, value, def.getType(), errors);
            }
        });

        // Strict mode: reject fields not in the schema (skip internal _meta fields)
        if (schema.isStrict()) {
            doc.getFields().fieldNames().forEachRemaining(fieldName -> {
                if (!fieldName.startsWith("_") && !schema.getFields().containsKey(fieldName)) {
                    errors.add("Unknown field '" + fieldName + "' (strict schema)");
                }
            });
        }

        return errors.isEmpty() ? ValidationResult.ok() : ValidationResult.fail(errors);
    }

    private void validateType(String field, JsonNode value, FieldType expected, List<String> errors) {
        boolean ok = switch (expected) {
            case STRING  -> value.isTextual();
            case INTEGER -> value.isIntegralNumber();
            case FLOAT   -> value.isNumber();
            case BOOLEAN -> value.isBoolean();
            case ARRAY   -> value.isArray();
            case OBJECT  -> value.isObject();
        };
        if (!ok) {
            errors.add("Field '" + field + "' expected " + expected.name().toLowerCase()
                + " but got " + value.getNodeType().name().toLowerCase());
        }
    }
}
