package jsondb.protocol.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;

public class Request {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String   requestId;
    private final String   op;
    private final String   collection;
    private final JsonNode body;
    /** True when this request was forwarded from another node (prevents re-broadcast of DDL). */
    private final boolean  forwarded;

    public Request(String requestId, String op, String collection, JsonNode body) {
        this(requestId, op, collection, body, false);
    }

    public Request(String requestId, String op, String collection, JsonNode body, boolean forwarded) {
        this.requestId  = requestId;
        this.op         = op;
        this.collection = collection;
        this.body       = body;
        this.forwarded  = forwarded;
    }

    public String   getRequestId()  { return requestId; }
    public String   getOp()         { return op; }
    public String   getCollection() { return collection; }
    public JsonNode getBody()       { return body; }
    public boolean  isForwarded()   { return forwarded; }

    /** Returns the document ID from the request body or filter, if present. */
    public String getDocumentId() {
        if (body == null) return null;
        if (body.has("id") && !body.get("id").isNull()) {
            return body.get("id").asText();
        }
        JsonNode filter = body.get("filter");
        if (filter != null && filter.has("id") && !filter.get("id").isNull()) {
            // Check for direct {id: "..."} or {$eq: {id: "..."}} etc.
            // Simplified for Phase 5: only support top-level "id" in filter
            JsonNode idNode = filter.get("id");
            if (idNode.isObject() && idNode.has("$eq")) {
                return idNode.get("$eq").asText();
            }
            if (idNode.isValueNode()) {
                return idNode.asText();
            }
        }
        return null;
    }

    /** Returns a copy of this request with {@code forwarded=true}. */
    public Request asForwarded() {
        return new Request(requestId, op, collection, body, true);
    }

    /**
     * Serialises this request to the wire JSON format understood by
     * {@link RequestDecoder}.  Used by {@link jsondb.distributed.partition.NodeForwarder}
     * to forward requests to peer nodes.
     */
    public byte[] toBytes() {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("requestId", requestId);
        root.put("op",        op);
        if (collection != null) root.put("collection", collection);
        else                    root.putNull("collection");
        if (body != null) root.set("body", body);
        else              root.putNull("body");
        if (forwarded)    root.put("forwarded", true);
        return root.toString().getBytes(StandardCharsets.UTF_8);
    }
}
