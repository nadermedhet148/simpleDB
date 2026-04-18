package jsondb.core.model;

public class FieldDefinition {
    private final FieldType type;
    private final boolean   required;
    private final boolean   unique;
    private final boolean   indexed;   // ← new in Phase 2.6

    /** Backward-compatible constructor — {@code indexed} defaults to false. */
    public FieldDefinition(FieldType type, boolean required, boolean unique) {
        this(type, required, unique, false);
    }

    public FieldDefinition(FieldType type, boolean required, boolean unique, boolean indexed) {
        this.type     = type;
        this.required = required;
        this.unique   = unique;
        this.indexed  = indexed;
    }

    public FieldType getType()  { return type; }
    public boolean isRequired() { return required; }
    public boolean isUnique()   { return unique; }

    /**
     * Returns {@code true} if an LSM index should be maintained for this field.
     * {@code unique: true} implies {@code indexed: true} automatically.
     */
    public boolean isIndexed()  { return indexed || unique; }
}
