package jsondb.core.query.filter;

import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

import java.util.List;

public class OrFilter implements FilterExpression {
    private final List<FilterExpression> children;

    public OrFilter(List<FilterExpression> children) {
        this.children = children;
    }

    @Override
    public boolean matches(Document document) {
        return children.stream().anyMatch(f -> f.matches(document));
    }
}
