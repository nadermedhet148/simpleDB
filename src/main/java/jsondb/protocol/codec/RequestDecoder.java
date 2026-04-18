package jsondb.protocol.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class RequestDecoder {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public Request decode(byte[] payload) throws IOException {
        JsonNode root = MAPPER.readTree(new String(payload, StandardCharsets.UTF_8));

        String   requestId  = root.path("requestId").asText("unknown");
        String   op         = root.path("op").asText();
        String   collection = root.path("collection").asText(null);
        JsonNode body       = root.path("body");

        if (op.isBlank()) {
            throw new IOException("Request is missing required field 'op'");
        }

        boolean forwarded = root.path("forwarded").asBoolean(false);
        return new Request(requestId, op, collection, body, forwarded);
    }
}
