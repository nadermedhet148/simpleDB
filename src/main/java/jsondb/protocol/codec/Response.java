package jsondb.protocol.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

public class Response {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String   requestId;
    private final String   status;    // "ok" | "error"
    private final JsonNode body;
    private final String   errorCode;
    private final String   errorMessage;
    /** Set for passthrough responses received from a remote node — returned verbatim. */
    private final byte[]   rawBytes;

    private Response(String requestId, String status, JsonNode body,
                     String errorCode, String errorMessage) {
        this.requestId    = requestId;
        this.status       = status;
        this.body         = body;
        this.errorCode    = errorCode;
        this.errorMessage = errorMessage;
        this.rawBytes     = null;
    }

    private Response(byte[] rawBytes) {
        this.rawBytes     = rawBytes;
        this.requestId    = null;
        this.status       = null;
        this.body         = null;
        this.errorCode    = null;
        this.errorMessage = null;
    }

    public static Response ok(String requestId, JsonNode body) {
        return new Response(requestId, "ok", body, null, null);
    }

    public static Response ok(String requestId, Object body) {
        return ok(requestId, MAPPER.valueToTree(body));
    }

    public static Response error(String requestId, String code, String message) {
        return new Response(requestId, "error", null, code, message);
    }

    /**
     * Wraps raw response bytes received from a remote node.
     * {@link #toBytes()} returns them verbatim — no re-encoding.
     */
    public static Response passthrough(byte[] rawBytes) {
        return new Response(rawBytes);
    }

    public static Response decode(byte[] bytes) {
        try {
            JsonNode root = MAPPER.readTree(bytes);
            String rid = root.path("requestId").asText();
            String status = root.path("status").asText();
            JsonNode body = root.get("body");
            String errCode = null;
            String errMsg = null;
            if (root.has("error") && !root.get("error").isNull()) {
                errCode = root.get("error").path("code").asText();
                errMsg = root.get("error").path("message").asText();
            }
            return new Response(rid, status, body, errCode, errMsg);
        } catch (Exception e) {
            return error("unknown", "DECODE_ERROR", e.getMessage());
        }
    }

    public Response decoded() {
        if (rawBytes == null) return this;
        return decode(rawBytes);
    }

    public String getStatus() { return status; }
    public String getErrorCode() { return errorCode; }
    public String getErrorMessage() { return errorMessage; }
    public JsonNode getBody() { return body; }
    public String getRequestId() { return requestId; }

    public boolean isOk() { return "ok".equals(status); }

    public byte[] toBytes() {
        if (rawBytes != null) return rawBytes;

        ObjectNode node = MAPPER.createObjectNode();
        node.put("requestId", requestId);
        node.put("status", status);

        if (body != null) {
            node.set("body", body);
        } else {
            node.putNull("body");
        }

        if (errorCode != null) {
            ObjectNode err = node.putObject("error");
            err.put("code", errorCode);
            err.put("message", errorMessage);
        } else {
            node.putNull("error");
        }

        return node.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
