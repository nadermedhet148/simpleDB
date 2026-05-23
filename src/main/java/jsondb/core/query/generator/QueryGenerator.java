package jsondb.core.query.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Auto-generates JSON queries from natural language-like descriptions.
 */
public class QueryGenerator {
    private static final ObjectMapper mapper = new ObjectMapper();

    public ObjectNode generate(String prompt) {
        ObjectNode query = mapper.createObjectNode();
        ObjectNode filter = mapper.createObjectNode();
        query.set("filter", filter);

        // 1. Handle LIMIT (e.g., "limit 10", "top 5")
        Matcher limitMatcher = Pattern.compile("(?i)(limit|top)\\s+(\\d+)").matcher(prompt);
        if (limitMatcher.find()) {
            query.put("limit", Integer.parseInt(limitMatcher.group(2)));
        }

        // 2. Handle OFFSET (e.g., "offset 20", "skip 5")
        Matcher offsetMatcher = Pattern.compile("(?i)(offset|skip)\\s+(\\d+)").matcher(prompt);
        if (offsetMatcher.find()) {
            query.put("offset", Integer.parseInt(offsetMatcher.group(2)));
        }

        // 3. Handle SORT (e.g., "sort by age desc", "order by name")
        Matcher sortMatcher = Pattern.compile("(?i)(sort|order)\\s+by\\s+([a-z0-9_]+)(?:\\s+(asc|desc))?").matcher(prompt);
        if (sortMatcher.find()) {
            ObjectNode sort = mapper.createObjectNode();
            sort.put("field", sortMatcher.group(2).toLowerCase());
            sort.put("direction", sortMatcher.group(3) != null ? sortMatcher.group(3).toLowerCase() : "asc");
            query.set("sort", sort);
        }

        // 4. Handle Filters
        
        // Equality: field = value, field is value
        Matcher eqMatcher = Pattern.compile("(?i)([a-z0-9_]+)\\s*(=|is)\\s*(\"[^\"]+\"|'[^']+'|[a-z0-9_]+|\\d+)").matcher(prompt);
        while (eqMatcher.find()) {
            String field = eqMatcher.group(1).toLowerCase();
            if (field.equals("sort") || field.equals("limit") || field.equals("offset") || field.equals("order")) continue;
            String valStr = eqMatcher.group(3).replaceAll("[\"']", "");
            if (valStr.matches("\\d+")) {
                filter.put(field, Integer.parseInt(valStr));
            } else if (valStr.equalsIgnoreCase("true") || valStr.equalsIgnoreCase("false")) {
                filter.put(field, Boolean.parseBoolean(valStr));
            } else {
                filter.put(field, valStr); // Preserve casing for strings
            }
        }

        // Comparison: > (gt), >= (gte), < (lt), <= (lte)
        parseComparison(prompt, "(?i)([a-z0-9_]+)\\s*(>|greater\\s+than)\\s*(\\d+)", "$gt", filter);
        parseComparison(prompt, "(?i)([a-z0-9_]+)\\s*(>=|greater\\s+than\\s+or\\s+equal\\s+to)\\s*(\\d+)", "$gte", filter);
        parseComparison(prompt, "(?i)([a-z0-9_]+)\\s*(<|less\\s+than)\\s*(\\d+)", "$lt", filter);
        parseComparison(prompt, "(?i)([a-z0-9_]+)\\s*(<=|less\\s+than\\s+or\\s+equal\\s+to)\\s*(\\d+)", "$lte", filter);

        // Exists: field exists, field is present
        Matcher existsMatcher = Pattern.compile("(?i)([a-z0-9_]+)\\s+(exists|present)").matcher(prompt);
        while (existsMatcher.find()) {
            String field = existsMatcher.group(1).toLowerCase();
            filter.putObject(field).put("$exists", true);
        }

        return query;
    }

    private void parseComparison(String prompt, String regex, String op, ObjectNode filter) {
        Matcher m = Pattern.compile(regex).matcher(prompt);
        while (m.find()) {
            String field = m.group(1).toLowerCase();
            int value = Integer.parseInt(m.group(m.groupCount()));
            if (filter.has(field) && filter.get(field).isObject()) {
                ((ObjectNode) filter.get(field)).put(op, value);
            } else {
                filter.putObject(field).put(op, value);
            }
        }
    }
}
