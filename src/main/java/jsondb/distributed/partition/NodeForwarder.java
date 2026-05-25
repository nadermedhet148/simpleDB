package jsondb.distributed.partition;

import jsondb.distributed.membership.NodeAddress;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.protocol.wire.WireCodec;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * Forwards a {@link Request} to a remote node over the standard TCP wire protocol and
 * returns the remote node's {@link Response} verbatim (passthrough — no re-encoding).
 *
 * <h3>Connection pool</h3>
 * Each target node gets a small pool of persistent {@link Socket}s that are reused
 * across forwards.  Re-using connections eliminates the per-request TCP 3-way-handshake
 * overhead and avoids OS ephemeral-port exhaustion under load.
 *
 * <p>A pooled socket that has broken (remote close, half-open, etc.) is detected on
 * write/read failure and discarded; the caller falls through to opening a fresh socket.
 * The pool is bounded ({@value #POOL_SIZE} per peer) so we never hold too many idle FDs.
 */
public class NodeForwarder {

    private static final Logger LOG        = Logger.getLogger(NodeForwarder.class.getName());
    private static final int    TIMEOUT_MS = 5_000;
    /** Max idle sockets kept per peer node. */
    private static final int    POOL_SIZE  = 8;

    /** nodeId → idle socket pool */
    private final ConcurrentHashMap<String, BlockingQueue<Socket>> pools =
            new ConcurrentHashMap<>();

    // ── Public API ────────────────────────────────────────────────────────────

    public Response forward(NodeAddress target, Request request) {
        // 1. Try a pooled (reused) connection first
        Socket pooled = poll(target);
        if (pooled != null) {
            Response resp = tryForward(pooled, target, request);
            if (resp != null) return resp;
            // socket was stale — fall through to fresh connection
            closeQuietly(pooled);
        }

        // 2. Open a fresh connection
        try {
            Socket sock = new Socket();
            sock.connect(new InetSocketAddress(target.host(), target.port()), TIMEOUT_MS);
            sock.setSoTimeout(TIMEOUT_MS);
            sock.setTcpNoDelay(true);
            sock.setKeepAlive(true);

            Response resp = tryForward(sock, target, request);
            if (resp != null) return resp;

            closeQuietly(sock);
            return Response.error(request.getRequestId(), "NODE_UNAVAILABLE",
                    "No response from " + target.id());
        } catch (IOException e) {
            LOG.warning("Forward to " + target.id() + " failed: " + e.getMessage());
            return Response.error(request.getRequestId(), "NODE_UNAVAILABLE",
                    "Failed to forward to " + target.id() + ": " + e.getMessage());
        }
    }

    // ── Internals ─────────────────────────────────────────────────────────────

    /**
     * Attempts a single request/response exchange on {@code sock}.
     * Returns the response on success, or {@code null} on any IO error (so the caller
     * can discard the socket and open a fresh one).
     * On success, the socket is returned to the pool for reuse.
     */
    private Response tryForward(Socket sock, NodeAddress target, Request request) {
        try {
            WireCodec.writePayload(sock.getOutputStream(), request.toBytes());
            byte[] responseBytes = WireCodec.readPayload(sock.getInputStream());
            // Return socket to pool for next forward
            offer(target, sock);
            return Response.passthrough(responseBytes);
        } catch (IOException e) {
            // Socket is broken — caller should discard it
            return null;
        }
    }

    private Socket poll(NodeAddress target) {
        BlockingQueue<Socket> pool = pools.get(target.id());
        if (pool == null) return null;
        Socket s = pool.poll();
        // Quick liveness check: a closed socket is immediately discarded
        if (s != null && (s.isClosed() || !s.isConnected())) {
            closeQuietly(s);
            return null;
        }
        return s;
    }

    private void offer(NodeAddress target, Socket sock) {
        BlockingQueue<Socket> pool = pools.computeIfAbsent(
                target.id(), id -> new ArrayBlockingQueue<>(POOL_SIZE));
        if (!pool.offer(sock)) {
            // Pool is full — close the extra socket rather than leak it
            closeQuietly(sock);
        }
    }

    private static void closeQuietly(Socket s) {
        try { s.close(); } catch (IOException ignored) {}
    }
}
