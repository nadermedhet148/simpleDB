package jsondb.server;

import io.javalin.Javalin;
import io.javalin.http.staticfiles.Location;
import jsondb.distributed.membership.GossipMembership;

import java.util.logging.Logger;

public class HttpServer {
    private static final Logger LOG = Logger.getLogger(HttpServer.class.getName());
    
    private final int port;
    private final Database database;
    private final RequestRouter router;
    private final GossipMembership membership;
    private Javalin app;

    public HttpServer(int port, Database database, RequestRouter router, GossipMembership membership) {
        this.port = port;
        this.database = database;
        this.router = router;
        this.membership = membership;
    }

    public void start() {
        app = Javalin.create(config -> {
            config.staticFiles.add("/ui", Location.CLASSPATH);
            config.router.apiBuilder(() -> RestApiRouter.mount(database, router, membership));
        });

        // SPA fallback: unknown paths return index.html
        app.error(404, ctx -> {
            if (!ctx.path().startsWith("/api")) {
                ctx.contentType("text/html");
                var stream = getClass().getResourceAsStream("/ui/index.html");
                if (stream != null) {
                    ctx.result(stream);
                } else {
                    ctx.result("<html><body><h1>JsonDB Web UI</h1><p>UI assets not found. Run 'npm run build' in 'ui/' folder.</p></body></html>");
                }
            }
        });

        app.start(port);
        LOG.info("HTTP Server started on port " + port);
    }

    public void stop() {
        if (app != null) {
            app.stop();
        }
    }
}
