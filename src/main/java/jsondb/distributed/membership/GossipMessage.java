package jsondb.distributed.membership;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Wire-serialisable gossip payload.  Sent as the {@code body} of a {@code gossipSync} request frame.
 */
public class GossipMessage {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String            fromId;
    private final List<MemberEntry> members;

    public GossipMessage(String fromId, List<MemberEntry> members) {
        this.fromId  = fromId;
        this.members = members;
    }

    public String            getFromId()  { return fromId; }
    public List<MemberEntry> getMembers() { return members; }

    /** One entry per member in the gossip table snapshot. */
    public record MemberEntry(String id, NodeState.Status status, long generation, long version) {}

    // ---- Serialisation ----

    /**
     * Encodes this message as a full request frame payload (compatible with
     * {@link jsondb.protocol.codec.RequestDecoder}).
     */
    public byte[] toRequestBytes(String requestId) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("requestId", requestId);
        root.put("op",        "gossipSync");
        root.putNull("collection");

        ObjectNode body = root.putObject("body");
        body.put("from", fromId);
        ArrayNode arr = body.putArray("members");
        for (MemberEntry e : members) {
            ObjectNode m = arr.addObject();
            m.put("id",         e.id());
            m.put("status",     e.status().name());
            m.put("generation", e.generation());
            m.put("version",    e.version());
        }
        return root.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Parses from the {@code body} node of an incoming gossipSync request. */
    public static GossipMessage fromBody(JsonNode body) {
        String fromId = body.path("from").asText();
        List<MemberEntry> entries = new ArrayList<>();
        body.path("members").forEach(m -> {
            String           id     = m.path("id").asText();
            NodeState.Status status = NodeState.Status.valueOf(m.path("status").asText("ALIVE"));
            long             gen    = m.path("generation").asLong(1);
            long             ver    = m.path("version").asLong(0);
            entries.add(new MemberEntry(id, status, gen, ver));
        });
        return new GossipMessage(fromId, entries);
    }
}
