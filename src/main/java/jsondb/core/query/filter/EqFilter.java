package jsondb.core.query.filter;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

public class EqFilter implements FilterExpression {
    private final String field;
    private final JsonNode expected;

    public EqFilter(String field, JsonNode expected) {
        this.field    = field;
        this.expected = expected;
    }

    public String   getField() { return field; }
    public JsonNode getValue() { return expected; }

    @Override
    public boolean matches(Document document) {
        JsonNode actual = document.get(field);
        if (actual == null || actual.isNull()) return expected.isNull();
        return actual.equals(expected);
    }
}
