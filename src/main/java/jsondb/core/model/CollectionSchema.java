package jsondb.core.model;

import java.util.Map;

public class CollectionSchema {
    private final String collectionName;
    private final Map<String, FieldDefinition> fields;
    private final boolean strict;

    public CollectionSchema(String collectionName, Map<String, FieldDefinition> fields, boolean strict) {
        this.collectionName = collectionName;
        this.fields = fields;
        this.strict = strict;
    }

    public String getCollectionName()             { return collectionName; }
    public Map<String, FieldDefinition> getFields() { return fields; }
    public boolean isStrict()                     { return strict; }
}
