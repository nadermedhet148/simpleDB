package jsondb.server;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Accepts TCP connections and dispatches each to a {@link ConnectionHandler} on a
 * virtual-thread executor (Java 21+).
 *
 * <p>Why virtual threads?  Each connection handler blocks while waiting for quorum
 * replication forwards to remote nodes ({@link NodeForwarder}).  With a fixed thread
 * pool those platform threads are occupied for the entire round-trip (up to 5 s each),
 * which starves incoming forwarded requests on the same node — causing a distributed
 * circular wait (deadlock) under moderate load.  Virtual threads are lightweight enough
 * that one per connection is free: they block on IO without occupying a platform thread,
 * so the server can always accept and process forwarded replication requests even while
 * hundreds of client requests are in-flight.
 */
public class TcpServer {
    private static final Logger LOG = Logger.getLogger(TcpServer.class.getName());

    private final int           port;
    @SuppressWarnings("unused")   // kept for API compat; virtual threads ignore the count
    private final int           threadPoolSize;
    private final RequestRouter router;

    private ServerSocket    serverSocket;
    private ExecutorService threadPool;
    private volatile boolean running = false;

    public TcpServer(int port, int threadPoolSize, RequestRouter router) {
        this.port           = port;
        this.threadPoolSize = threadPoolSize;
        this.router         = router;
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket(port);
        // Virtual-thread-per-task: each accepted connection gets its own virtual thread.
        // This prevents the fixed-pool deadlock where forwarding threads starve incoming
        // replication-forwarded requests on the same port.
        threadPool = Executors.newVirtualThreadPerTaskExecutor();
        running      = true;

        LOG.info("JsonDB TCP server listening on port " + port + " (virtual-thread mode)");

        Thread acceptThread = new Thread(this::acceptLoop, "jsondb-acceptor");
        acceptThread.setDaemon(false);
        acceptThread.start();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = serverSocket.accept();
                client.setTcpNoDelay(true);
                threadPool.submit(new ConnectionHandler(client, router));
            } catch (SocketException e) {
                if (running) LOG.log(Level.WARNING, "Accept error", e);
            } catch (IOException e) {
                LOG.log(Level.WARNING, "Failed to accept connection", e);
            }
        }
    }

    public void stop() {
        running = false;
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (IOException e) {
            LOG.warning("Error closing server socket: " + e.getMessage());
        }
        if (threadPool != null) {
            threadPool.shutdown();
            try {
                if (!threadPool.awaitTermination(10, TimeUnit.SECONDS)) {
                    threadPool.shutdownNow();
                }
            } catch (InterruptedException e) {
                threadPool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        LOG.info("JsonDB server stopped");
    }
}
