package jsondb.core.query;

import jsondb.core.model.FieldDefinition;
import jsondb.core.model.FieldType;
import jsondb.storage.api.StorageException;
import jsondb.storage.index.FieldIndex;
import jsondb.storage.index.IndexManager;
import jsondb.storage.index.TypedKeyEncoder;
import jsondb.core.query.filter.*;

import java.util.List;
import java.util.Optional;

/**
 * Inspects a {@link FilterExpression} and, when possible, returns an {@link IndexScan} that
 * narrows the candidate document set using a RocksDB index rather than a full scan.
 *
 * Supported patterns:
 *   - {@code EqFilter} on an indexed field           → point lookup
 *   - {@code ComparisonFilter} on an indexed field    → one-sided range scan
 *   - {@code AndFilter} containing either of the above → index on the most selective sub-filter
 *
 * The caller always re-applies the full in-memory filter after the index scan, so the index
 * result may be a superset (no correctness risk from inclusive range bounds).
 */
public class IndexedQueryPlanner {

    private IndexedQueryPlanner() {}

    public static Optional<IndexScan> plan(FilterExpression filter, IndexManager indexes) {
        if (indexes == null) return Optional.empty();

        if (filter instanceof EqFilter eq) {
            return planEq(eq, indexes);
        }
        if (filter instanceof ComparisonFilter cf) {
            return planComparison(cf, indexes);
        }
        if (filter instanceof AndFilter af) {
            for (FilterExpression child : af.getChildren()) {
                Optional<IndexScan> scan = plan(child, indexes);
                if (scan.isPresent()) return scan;
            }
        }
        return Optional.empty();
    }

    // ---- helpers ----

    private static Optional<IndexScan> planEq(EqFilter eq, IndexManager indexes) {
        return indexes.indexFor(eq.getField()).map(idx -> {
            FieldType type  = fieldType(eq.getField(), indexes);
            Object    value = TypedKeyEncoder.jsonToObject(type, eq.getValue());
            return new IndexScan(idx, value, null, null);
        });
    }

    private static Optional<IndexScan> planComparison(ComparisonFilter cf, IndexManager indexes) {
        return indexes.indexFor(cf.getField()).map(idx -> {
            FieldType type  = fieldType(cf.getField(), indexes);
            Object    value = TypedKeyEncoder.jsonToObject(type, cf.getValue());
            return switch (cf.getOp()) {
                case GT, GTE -> new IndexScan(idx, null, value, null);  // lower bound
                case LT, LTE -> new IndexScan(idx, null, null, value);  // upper bound
            };
        });
    }

    private static FieldType fieldType(String fieldName, IndexManager indexes) {
        FieldDefinition fd = indexes.getSchema().getFields().get(fieldName);
        return fd != null ? fd.getType() : FieldType.STRING;
    }

    // ---- IndexScan ----

    /**
     * Encapsulates a planned index access: either a point lookup or a range scan.
     * Call {@link #execute()} to get the candidate document IDs.
     */
    public record IndexScan(FieldIndex index, Object point, Object rangeFrom, Object rangeTo) {

        public List<String> execute() throws StorageException {
            if (point != null) return index.lookup(point);
            return index.range(rangeFrom, rangeTo);
        }
    }
}
