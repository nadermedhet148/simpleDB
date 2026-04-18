package jsondb.core.query;

import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.core.model.Document;

import java.util.List;

public class ProjectionSpec {
    private final List<String> include; // null means include all fields

    public ProjectionSpec(List<String> include) {
        this.include = include;
    }

    public static ProjectionSpec all() { return new ProjectionSpec(null); }

    public Document apply(Document doc) {
        if (include == null || include.isEmpty()) return doc;

        ObjectNode result = doc.getFields().objectNode();
        // id is always included
        result.set("id", doc.getFields().get("id"));

        for (String field : include) {
            if (!field.equals("id") && doc.getFields().has(field)) {
                result.set(field, doc.getFields().get(field));
            }
        }
        return new Document(doc.getId(), result);
    }
}
