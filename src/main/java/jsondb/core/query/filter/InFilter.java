package jsondb.core.query.filter;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

import java.util.HashSet;
import java.util.Set;

/** Matches if the document field value is in (or not in) the provided list. */
public class InFilter implements FilterExpression {
    private final String field;
    private final Set<String> values;
    private final boolean negate; // true = $nin

    public InFilter(String field, JsonNode listNode, boolean negate) {
        this.field  = field;
        this.negate = negate;
        this.values = new HashSet<>();
        if (listNode.isArray()) {
            listNode.forEach(n -> values.add(n.asText()));
        }
    }

    @Override
    public boolean matches(Document document) {
        JsonNode actual = document.get(field);
        if (actual == null || actual.isNull()) return negate;
        boolean found = values.contains(actual.asText());
        return negate != found;
    }
}
