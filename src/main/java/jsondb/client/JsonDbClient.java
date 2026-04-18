package jsondb.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import jsondb.protocol.codec.Request;
import jsondb.protocol.codec.Response;
import jsondb.protocol.wire.WireCodec;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Basic client for JsonDB.
 * Supports connection pooling, basic retry logic, and a fluent API for DML operations.
 */
public class JsonDbClient implements AutoCloseable {

    private final List<String>     seeds;
    private final AtomicLong      requestIdGen = new AtomicLong(1);
    private final ObjectMapper    mapper       = new ObjectMapper();
    private final Map<String, Socket> pool       = new HashMap<>();

    public JsonDbClient(String... seeds) {
        this.seeds = new ArrayList<>(Arrays.asList(seeds));
    }

    public static JsonDbClient connect(String... seeds) {
        return new JsonDbClient(seeds);
    }

    public CollectionHandle collection(String name) {
        return new CollectionHandle(name);
    }

    public Response getMetrics() throws Exception {
        String rid = String.valueOf(requestIdGen.getAndIncrement());
        Request req = new Request(rid, "getMetrics", null, null);
        return sendWithRetry(req);
    }

    private synchronized Response sendWithRetry(Request request) throws Exception {
        Exception lastError = null;
        // Try all seeds in order until one succeeds
        for (String hostPort : seeds) {
            try {
                Socket s = getOrCreateSocket(hostPort);
                
                OutputStream out = s.getOutputStream();
                WireCodec.writePayload(out, request.toBytes());

                InputStream in = s.getInputStream();
                byte[] payload = WireCodec.readPayload(in);
                return Response.decode(payload).decoded();
            } catch (Exception e) {
                lastError = e;
                closeSocket(hostPort);
            }
        }
        throw new Exception("Request failed after trying all seeds: " + 
            (lastError != null ? lastError.getMessage() : "unknown error"), lastError);
    }

    private Socket getOrCreateSocket(String hostPort) throws Exception {
        Socket s = pool.get(hostPort);
        if (s == null || s.isClosed() || !s.isConnected()) {
            String[] parts = hostPort.split(":");
            s = new Socket(parts[0], Integer.parseInt(parts[1]));
            s.setKeepAlive(true);
            s.setSoTimeout(10000); // 10s timeout for reads
            pool.put(hostPort, s);
        }
        return s;
    }

    private void closeSocket(String hostPort) {
        Socket s = pool.remove(hostPort);
        if (s != null) {
            try { s.close(); } catch (Exception ignored) {}
        }
    }

    /** Fluent handle for collection operations. */
    public class CollectionHandle {
        private final String name;

        public CollectionHandle(String name) { this.name = name; }

        public Response insert(Map<String, Object> doc) throws Exception {
            String rid = String.valueOf(requestIdGen.getAndIncrement());
            Request req = new Request(rid, "insert", name, mapper.valueToTree(doc));
            return sendWithRetry(req);
        }

        public QueryBuilder find(Map<String, Object> filter) {
            return new QueryBuilder(filter);
        }

        public Response update(Map<String, Object> filter, Map<String, Object> patch, boolean multi) throws Exception {
            String rid = String.valueOf(requestIdGen.getAndIncrement());
            Map<String, Object> body = new HashMap<>();
            body.put("filter", filter);
            body.put("patch", patch);
            body.put("multi", multi);
            Request req = new Request(rid, "update", name, mapper.valueToTree(body));
            return sendWithRetry(req);
        }

        public Response delete(Map<String, Object> filter, boolean multi) throws Exception {
            String rid = String.valueOf(requestIdGen.getAndIncrement());
            Map<String, Object> body = new HashMap<>();
            body.put("filter", filter);
            body.put("multi", multi);
            Request req = new Request(rid, "delete", name, mapper.valueToTree(body));
            return sendWithRetry(req);
        }

        /** Fluent builder for find queries. */
        public class QueryBuilder {
            private final Map<String, Object> queryBody = new HashMap<>();

            public QueryBuilder(Map<String, Object> filter) {
                queryBody.put("filter", filter);
            }

            public QueryBuilder sort(String field, String order) {
                queryBody.put("sort", Map.of("field", field, "order", order));
                return this;
            }

            public QueryBuilder limit(int limit) {
                queryBody.put("limit", limit);
                return this;
            }

            public QueryBuilder offset(int offset) {
                queryBody.put("offset", offset);
                return this;
            }

            public Response execute() throws Exception {
                String rid = String.valueOf(requestIdGen.getAndIncrement());
                Request req = new Request(rid, "find", name, mapper.valueToTree(queryBody));
                return sendWithRetry(req);
            }
        }
    }

    @Override
    public synchronized void close() {
        for (Socket s : pool.values()) {
            try { s.close(); } catch (Exception ignored) {}
        }
        pool.clear();
    }
}
