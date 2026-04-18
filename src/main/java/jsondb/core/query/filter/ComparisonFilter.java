package jsondb.core.query.filter;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

public class ComparisonFilter implements FilterExpression {

    public enum Op { GT, GTE, LT, LTE }

    private final String field;
    private final Op op;
    private final JsonNode value;

    public ComparisonFilter(String field, Op op, JsonNode value) {
        this.field = field;
        this.op    = op;
        this.value = value;
    }

    public String   getField() { return field; }
    public Op       getOp()    { return op; }
    public JsonNode getValue() { return value; }

    @Override
    public boolean matches(Document document) {
        JsonNode actual = document.get(field);
        if (actual == null || actual.isNull()) return false;

        int cmp;
        if (value.isNumber() && actual.isNumber()) {
            cmp = Double.compare(actual.asDouble(), value.asDouble());
        } else {
            cmp = actual.asText().compareTo(value.asText());
        }

        return switch (op) {
            case GT  -> cmp > 0;
            case GTE -> cmp >= 0;
            case LT  -> cmp < 0;
            case LTE -> cmp <= 0;
        };
    }
}
