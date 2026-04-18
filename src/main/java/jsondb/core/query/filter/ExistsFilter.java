package jsondb.core.query.filter;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

/** Matches if a field is present ($exists: true) or absent ($exists: false). */
public class ExistsFilter implements FilterExpression {
    private final String field;
    private final boolean shouldExist;

    public ExistsFilter(String field, boolean shouldExist) {
        this.field       = field;
        this.shouldExist = shouldExist;
    }

    @Override
    public boolean matches(Document document) {
        JsonNode actual = document.get(field);
        boolean exists  = actual != null && !actual.isNull();
        return exists == shouldExist;
    }
}
