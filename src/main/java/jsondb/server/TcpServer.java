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
 * Accepts TCP connections and dispatches each to a {@link ConnectionHandler} thread.
 */
public class TcpServer {
    private static final Logger LOG = Logger.getLogger(TcpServer.class.getName());

    private final int           port;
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
        threadPool   = Executors.newFixedThreadPool(threadPoolSize);
        running      = true;

        LOG.info("JsonDB TCP server listening on port " + port);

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
