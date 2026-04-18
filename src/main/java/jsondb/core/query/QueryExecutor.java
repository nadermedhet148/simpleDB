package jsondb.core.query;

import jsondb.core.engine.CollectionIndex;
import jsondb.core.model.Document;
import jsondb.core.query.filter.EqFilter;
import jsondb.storage.api.StorageBackend;
import jsondb.storage.api.StorageException;
import jsondb.storage.index.IndexManager;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public class QueryExecutor {

    /**
     * Executes a query plan.  When an {@link IndexManager} is available and the filter is
     * index-compatible, candidate IDs are fetched from the index (fast path) instead of doing
     * a full scan.
     */
    public List<Document> execute(QueryPlan plan, StorageBackend storage,
                                  IndexManager indexes) throws StorageException {
        return execute(plan, storage, indexes, null);
    }

    public List<Document> execute(QueryPlan plan, StorageBackend storage,
                                  IndexManager indexes,
                                  List<CollectionIndex> inMemoryIndexes) throws StorageException {
        
        // 1. Try in-memory indexes first (fastest) for equality lookups on unique fields
        if (inMemoryIndexes != null && !inMemoryIndexes.isEmpty() && plan.getFilter() instanceof EqFilter eq) {
            for (CollectionIndex idx : inMemoryIndexes) {
                if (idx.getFieldName().equals(eq.getField())) {
                    Optional<String> id = idx.lookup(eq.getValue().asText());
                    if (id.isPresent()) {
                        Optional<Document> doc = storage.findById(id.get());
                        if (doc.isPresent() && plan.getFilter().matches(doc.get())) {
                            return Stream.of(doc.get())
                                    .map(d -> plan.getProjection().apply(d))
                                    .toList();
                        }
                    }
                    return List.of(); // No match for unique field
                }
            }
        }

        // 2. Try RocksDB persistent indexes
        Optional<IndexedQueryPlanner.IndexScan> scan =
                IndexedQueryPlanner.plan(plan.getFilter(), indexes);

        Stream<Document> stream;
        if (scan.isPresent()) {
            List<String> ids = scan.get().execute();
            stream = ids.stream()
                    .map(id -> {
                        try { return storage.findById(id); }
                        catch (StorageException e) { return Optional.<Document>empty(); }
                    })
                    .filter(Optional::isPresent)
                    .map(Optional::get);
        } else {
            // 3. Slow path: full scan
            stream = storage.findAll().stream();
        }

        // Final filtering, sorting, and pagination
        stream = stream.filter(doc -> plan.getFilter().matches(doc))
                       .sorted(plan.getSort().comparator());

        if (plan.getOffset() > 0) stream = stream.skip(plan.getOffset());
        if (plan.getLimit()  > 0) stream = stream.limit(plan.getLimit());

        return stream.map(doc -> plan.getProjection().apply(doc)).toList();
    }

    /** Convenience overload — no index (full scan). */
    public List<Document> execute(QueryPlan plan, StorageBackend storage) throws StorageException {
        return execute(plan, storage, null, null);
    }
}
