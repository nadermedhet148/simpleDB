package jsondb.distributed.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jsondb.distributed.membership.GossipMembership;
import jsondb.distributed.membership.GossipMessage;
import jsondb.distributed.membership.NodeState;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;

import java.util.Map;

/**
 * Handles incoming {@code gossipSync} requests.
 *
 * <p>Merges the sender's member table into our own, then responds with our current member table
 * so the sender can bootstrap bidirectionally in a single round-trip.
 *
 * <p>Must always return a non-null {@link Response} because
 * {@link jsondb.server.ConnectionHandler} unconditionally writes a response frame.
 */
public class GossipHandler {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final GossipMembership membership;

    public GossipHandler(GossipMembership membership) {
        this.membership = membership;
    }

    public Response handle(Request request) {
        try {
            GossipMessage incoming = GossipMessage.fromBody(request.getBody());
            membership.merge(incoming);
        } catch (Exception e) {
            // Never fail a gossip — log and return ok with our table so sender can still learn
        }
        return Response.ok(request.getRequestId(), buildMemberTableJson());
    }

    private ObjectNode buildMemberTableJson() {
        ObjectNode root    = MAPPER.createObjectNode();
        // Include "from" so the receiver can parse this ack as a GossipMessage via fromBody()
        root.put("from", membership.getSelf().id());
        ArrayNode  members = root.putArray("members");
        for (Map.Entry<String, NodeState> entry : membership.getMembersCopy().entrySet()) {
            ObjectNode m = members.addObject();
            m.put("id",         entry.getKey());
            m.put("status",     entry.getValue().getStatus().name());
            m.put("generation", entry.getValue().getGeneration());
            m.put("version",    entry.getValue().getVersion());
        }
        return root;
    }
}
