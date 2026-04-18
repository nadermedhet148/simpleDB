package jsondb.distributed.partition;

import jsondb.distributed.membership.NodeAddress;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.protocol.wire.WireCodec;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.logging.Logger;

/**
 * Forwards a {@link Request} to a remote node over the standard TCP wire protocol and returns
 * the remote node's {@link Response} verbatim (passthrough — no re-encoding).
 *
 * <p>A new TCP connection is opened per forwarded request (connection pooling is Phase 5).
 */
public class NodeForwarder {

    private static final Logger LOG        = Logger.getLogger(NodeForwarder.class.getName());
    private static final int    TIMEOUT_MS = 5_000;

    public Response forward(NodeAddress target, Request request) {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress(target.host(), target.port()), TIMEOUT_MS);
            sock.setSoTimeout(TIMEOUT_MS);
            WireCodec.writePayload(sock.getOutputStream(), request.toBytes());
            byte[] responseBytes = WireCodec.readPayload(sock.getInputStream());
            return Response.passthrough(responseBytes);
        } catch (IOException e) {
            LOG.warning("Forward to " + target.id() + " failed: " + e.getMessage());
            return Response.error(request.getRequestId(), "NODE_UNAVAILABLE",
                    "Failed to forward to " + target.id() + ": " + e.getMessage());
        }
    }
}
