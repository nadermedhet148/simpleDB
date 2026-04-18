package jsondb.core.query;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.query.filter.*;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses a JSON query body into a {@link QueryPlan}.
 *
 * Expected body structure for find/update/delete:
 * {
 *   "filter":     { ... },
 *   "projection": { "include": ["field1", "field2"] },
 *   "sort":       { "field": "age", "direction": "asc" },
 *   "limit":      10,
 *   "offset":     0
 * }
 */
public class QueryParser {

    public QueryPlan parse(JsonNode body) {
        FilterExpression filter = parseFilter(body.path("filter"));
        ProjectionSpec   proj   = parseProjection(body.path("projection"));
        SortSpec         sort   = parseSort(body.path("sort"));
        int limit  = body.path("limit").asInt(0);
        int offset = body.path("offset").asInt(0);

        return new QueryPlan(filter, proj, sort, limit, offset);
    }

    // ---- Filter parsing ----

    public FilterExpression parseFilter(JsonNode filterNode) {
        if (filterNode == null || filterNode.isMissingNode() || filterNode.isNull()) {
            return doc -> true; // match all
        }

        List<FilterExpression> conditions = new ArrayList<>();

        filterNode.fields().forEachRemaining(entry -> {
            String  key   = entry.getKey();
            JsonNode value = entry.getValue();

            conditions.add(switch (key) {
                case "$and" -> {
                    List<FilterExpression> sub = new ArrayList<>();
                    value.forEach(n -> sub.add(parseFilter(n)));
                    yield new AndFilter(sub);
                }
                case "$or" -> {
                    List<FilterExpression> sub = new ArrayList<>();
                    value.forEach(n -> sub.add(parseFilter(n)));
                    yield new OrFilter(sub);
                }
                case "$not" -> new NotFilter(parseFilter(value));
                default     -> parseFieldCondition(key, value);
            });
        });

        if (conditions.isEmpty()) return doc -> true;
        if (conditions.size() == 1) return conditions.get(0);
        return new AndFilter(conditions);
    }

    private FilterExpression parseFieldCondition(String field, JsonNode value) {
        // Bare value → EqFilter
        if (!value.isObject()) return new EqFilter(field, value);

        // Object with operators
        List<FilterExpression> conditions = new ArrayList<>();
        value.fields().forEachRemaining(entry -> {
            String  op      = entry.getKey();
            JsonNode opValue = entry.getValue();

            FilterExpression filter = switch (op) {
                case "$eq"       -> new EqFilter(field, opValue);
                case "$ne"       -> new NotFilter(new EqFilter(field, opValue));
                case "$gt"       -> new ComparisonFilter(field, ComparisonFilter.Op.GT,  opValue);
                case "$gte"      -> new ComparisonFilter(field, ComparisonFilter.Op.GTE, opValue);
                case "$lt"       -> new ComparisonFilter(field, ComparisonFilter.Op.LT,  opValue);
                case "$lte"      -> new ComparisonFilter(field, ComparisonFilter.Op.LTE, opValue);
                case "$in"       -> new InFilter(field, opValue, false);
                case "$nin"      -> new InFilter(field, opValue, true);
                case "$contains" -> new ContainsFilter(field, opValue);
                case "$exists"   -> new ExistsFilter(field, opValue.asBoolean());
                case "$regex"    -> new RegexFilter(field, opValue.asText());
                default          -> throw new IllegalArgumentException("Unknown filter operator: " + op);
            };
            conditions.add(filter);
        });

        if (conditions.size() == 1) return conditions.get(0);
        return new AndFilter(conditions);
    }

    // ---- Projection parsing ----

    private ProjectionSpec parseProjection(JsonNode projNode) {
        if (projNode == null || projNode.isMissingNode() || projNode.isNull()) {
            return ProjectionSpec.all();
        }
        JsonNode include = projNode.path("include");
        if (include.isMissingNode() || !include.isArray()) return ProjectionSpec.all();

        List<String> fields = new ArrayList<>();
        include.forEach(n -> fields.add(n.asText()));
        return new ProjectionSpec(fields);
    }

    // ---- Sort parsing ----

    private SortSpec parseSort(JsonNode sortNode) {
        if (sortNode == null || sortNode.isMissingNode() || sortNode.isNull()) {
            return SortSpec.none();
        }
        String field    = sortNode.path("field").asText(null);
        boolean asc     = !"desc".equalsIgnoreCase(sortNode.path("direction").asText("asc"));
        return new SortSpec(field, asc);
    }
}
