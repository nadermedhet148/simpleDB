package jsondb.core.query.filter;

import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

import java.util.List;

public class AndFilter implements FilterExpression {
    private final List<FilterExpression> children;

    public AndFilter(List<FilterExpression> children) {
        this.children = children;
    }

    public List<FilterExpression> getChildren() { return children; }

    @Override
    public boolean matches(Document document) {
        return children.stream().allMatch(f -> f.matches(document));
    }
}
