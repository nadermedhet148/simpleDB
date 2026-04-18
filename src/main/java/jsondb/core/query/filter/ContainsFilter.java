package jsondb.core.query.filter;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

/** Matches if an array field contains the specified value. */
public class ContainsFilter implements FilterExpression {
    private final String field;
    private final JsonNode needle;

    public ContainsFilter(String field, JsonNode needle) {
        this.field  = field;
        this.needle = needle;
    }

    @Override
    public boolean matches(Document document) {
        JsonNode actual = document.get(field);
        if (actual == null || !actual.isArray()) return false;
        for (JsonNode item : actual) {
            if (item.equals(needle)) return true;
        }
        return false;
    }
}
