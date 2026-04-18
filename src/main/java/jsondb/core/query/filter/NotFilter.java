package jsondb.core.query.filter;

import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

public class NotFilter implements FilterExpression {
    private final FilterExpression inner;

    public NotFilter(FilterExpression inner) {
        this.inner = inner;
    }

    @Override
    public boolean matches(Document document) {
        return !inner.matches(document);
    }
}
