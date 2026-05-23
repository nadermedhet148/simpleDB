package jsondb.core.query.generator;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class DocumentGeneratorTest {
    private final DocumentGenerator generator = new DocumentGenerator();

    @Test
    public void testSimpleKeyValue() {
        ObjectNode doc = generator.generate("name: John");
        assertEquals("John", doc.get("name").asText());
    }

    @Test
    public void testMultipleValues() {
        ObjectNode doc = generator.generate("name: Alice, age: 25, active: true");
        assertEquals("Alice", doc.get("name").asText());
        assertEquals(25, doc.get("age").asInt());
        assertTrue(doc.get("active").asBoolean());
    }

    @Test
    public void testQuotedValues() {
        ObjectNode doc = generator.generate("city: 'New York', bio: \"Software Engineer\"");
        assertEquals("New York", doc.get("city").asText());
        assertEquals("Software Engineer", doc.get("bio").asText());
    }

    @Test
    public void testEqualsSign() {
        ObjectNode doc = generator.generate("id=123, status=active");
        assertEquals(123, doc.get("id").asInt());
        assertEquals("active", doc.get("status").asText());
    }

    @Test
    public void testFloats() {
        ObjectNode doc = generator.generate("price: 19.99, rating: 4.5");
        assertEquals(19.99, doc.get("price").asDouble());
        assertEquals(4.5, doc.get("rating").asDouble());
    }
}
