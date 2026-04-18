package jsondb.core.query;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.Document;

import java.util.Comparator;

public class SortSpec {
    private final String field;
    private final boolean ascending;

    public SortSpec(String field, boolean ascending) {
        this.field     = field;
        this.ascending = ascending;
    }

    public static SortSpec none() { return new SortSpec(null, true); }

    public Comparator<Document> comparator() {
        if (field == null) return Comparator.comparing(Document::getId);

        Comparator<Document> cmp = Comparator.comparing(doc -> {
            JsonNode value = doc.get(field);
            if (value == null) return "";
            // Numeric sort when both sides are numbers
            if (value.isNumber()) return value.asDouble() + "";
            return value.asText();
        });

        // For purely numeric comparisons we need a different comparator
        Comparator<Document> numericCmp = (a, b) -> {
            JsonNode va = a.get(field);
            JsonNode vb = b.get(field);
            if (va == null && vb == null) return 0;
            if (va == null) return -1;
            if (vb == null) return 1;
            if (va.isNumber() && vb.isNumber()) {
                return Double.compare(va.asDouble(), vb.asDouble());
            }
            return va.asText().compareTo(vb.asText());
        };

        return ascending ? numericCmp : numericCmp.reversed();
    }
}
