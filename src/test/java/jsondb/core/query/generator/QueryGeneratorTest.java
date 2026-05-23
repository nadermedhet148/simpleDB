package jsondb.core.query.generator;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class QueryGeneratorTest {
    private final QueryGenerator generator = new QueryGenerator();

    @Test
    public void testLimit() {
        ObjectNode query = generator.generate("limit 10");
        assertEquals(10, query.get("limit").asInt());
    }

    @Test
    public void testSort() {
        ObjectNode query = generator.generate("sort by age desc");
        assertEquals("age", query.get("sort").get("field").asText());
        assertEquals("desc", query.get("sort").get("direction").asText());
    }

    @Test
    public void testEqFilter() {
        ObjectNode query = generator.generate("name is 'John'");
        assertEquals("John", query.get("filter").get("name").asText());
    }

    @Test
    public void testNumericFilter() {
        ObjectNode query = generator.generate("age = 25");
        assertEquals(25, query.get("filter").get("age").asInt());
    }

    @Test
    public void testComparisonFilter() {
        ObjectNode query = generator.generate("age > 20");
        assertTrue(query.get("filter").get("age").isObject());
        assertEquals(20, query.get("filter").get("age").get("$gt").asInt());
    }

    @Test
    public void testCombined() {
        ObjectNode query = generator.generate("find users where age > 18 and status is active limit 5 sort by name desc");
        assertEquals(5, query.get("limit").asInt());
        assertEquals("name", query.get("sort").get("field").asText());
        assertEquals("desc", query.get("sort").get("direction").asText());
        assertEquals("active", query.get("filter").get("status").asText());
        assertEquals(18, query.get("filter").get("age").get("$gt").asInt());
    }
}
