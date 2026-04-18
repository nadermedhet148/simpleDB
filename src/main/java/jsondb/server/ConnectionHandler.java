package jsondb.server;

import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.RequestDecoder;
import jsondb.protocol.codec.Response;
import jsondb.protocol.wire.WireCodec;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Handles one TCP connection for its lifetime.
 * Runs in a dedicated thread from the server's thread pool.
 *
 * Loop: read frame → decode request → dispatch → encode response → write frame
 */
public class ConnectionHandler implements Runnable {
    private static final Logger LOG = Logger.getLogger(ConnectionHandler.class.getName());

    private final Socket         socket;
    private final RequestRouter  router;
    private final RequestDecoder decoder = new RequestDecoder();

    public ConnectionHandler(Socket socket, RequestRouter router) {
        this.socket = socket;
        this.router = router;
    }

    @Override
    public void run() {
        String remote = socket.getRemoteSocketAddress().toString();
        LOG.fine("Connection opened: " + remote);

        try (socket) {
            InputStream  in  = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            while (!socket.isClosed()) {
                byte[] payload;
                try {
                    payload = WireCodec.readPayload(in);
                } catch (EOFException e) {
                    break; // clean disconnect
                } catch (IOException e) {
                    LOG.fine("Read error from " + remote + ": " + e.getMessage());
                    break;
                }

                Response response;
                try {
                    Request request = decoder.decode(payload);
                    response = router.dispatch(request);
                } catch (IOException e) {
                    response = Response.error("unknown", "INVALID_REQUEST",
                        "Failed to decode request: " + e.getMessage());
                }

                WireCodec.writePayload(out, response.toBytes());
            }
        } catch (IOException e) {
            LOG.log(Level.FINE, "Connection error from " + remote, e);
        } finally {
            LOG.fine("Connection closed: " + remote);
        }
    }
}
