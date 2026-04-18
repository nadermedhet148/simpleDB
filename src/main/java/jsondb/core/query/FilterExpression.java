package jsondb.core.query;

import jsondb.core.model.Document;

@FunctionalInterface
public interface FilterExpression {
    boolean matches(Document document);
}
