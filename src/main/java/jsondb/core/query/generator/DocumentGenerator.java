package jsondb.core.query.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Generates JSON documents from simple key-value descriptions.
 */
public class DocumentGenerator {
    private static final ObjectMapper mapper = new ObjectMapper();

    public ObjectNode generate(String prompt) {
        ObjectNode doc = mapper.createObjectNode();
        
        // Match key: value or key = value
        // Handles: 
        // name: "John Doe"
        // age: 30
        // active = true
        // city: 'New York'
        Pattern pattern = Pattern.compile("([a-zA-Z0-9_]+)\\s*[:=]\\s*(\"[^\"]*\"|'[^']*'|[^,\\s]+)");
        Matcher matcher = pattern.matcher(prompt);
        
        while (matcher.find()) {
            String key = matcher.group(1);
            String valStr = matcher.group(2).trim();
            
            // Remove quotes if present
            if ((valStr.startsWith("\"") && valStr.endsWith("\"")) || 
                (valStr.startsWith("'") && valStr.endsWith("'"))) {
                valStr = valStr.substring(1, valStr.length() - 1);
                doc.put(key, valStr);
            } else if (valStr.equalsIgnoreCase("true") || valStr.equalsIgnoreCase("false")) {
                doc.put(key, Boolean.parseBoolean(valStr));
            } else if (valStr.matches("-?\\d+")) {
                doc.put(key, Long.parseLong(valStr));
            } else if (valStr.matches("-?\\d*\\.\\d+")) {
                doc.put(key, Double.parseDouble(valStr));
            } else {
                doc.put(key, valStr);
            }
        }
        
        return doc;
    }
}
