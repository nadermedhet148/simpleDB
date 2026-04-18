package jsondb.storage.wal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.time.Instant;

/**
 * A single WAL log record. Two records are written per mutation:
 * one with {@code committed=false} (intent) and one with {@code committed=true} (commit).
 */
public class WalEntry {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final long    lsn;
    private final String  op;          // "insert" | "update" | "delete"
    private final String  collection;
    private final String  id;
    private final String  dataJson;    // full document JSON; null for delete
    private final Instant ts;
    private final boolean committed;

    public WalEntry(long lsn, String op, String collection, String id,
                    String dataJson, Instant ts, boolean committed) {
        this.lsn        = lsn;
        this.op         = op;
        this.collection = collection;
        this.id         = id;
        this.dataJson   = dataJson;
        this.ts         = ts;
        this.committed  = committed;
    }

    public long    getLsn()        { return lsn; }
    public String  getOp()         { return op; }
    public String  getCollection() { return collection; }
    public String  getId()         { return id; }
    public String  getDataJson()   { return dataJson; }
    public Instant getTs()         { return ts; }
    public boolean isCommitted()   { return committed; }

    /** Returns a copy of this entry with {@code committed=true}. */
    public WalEntry asCommitted() {
        return new WalEntry(lsn, op, collection, id, dataJson, ts, true);
    }

    public String toJson() {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("lsn",        lsn);
        node.put("op",         op);
        node.put("collection", collection);
        node.put("id",         id);
        if (dataJson != null) node.put("data", dataJson);
        else                  node.putNull("data");
        node.put("ts",         ts.toString());
        node.put("committed",  committed);
        return node.toString();
    }

    public static WalEntry fromJson(String json) throws IOException {
        JsonNode node     = MAPPER.readTree(json);
        long    lsn       = node.get("lsn").asLong();
        String  op        = node.get("op").asText();
        String  coll      = node.get("collection").asText();
        String  id        = node.get("id").asText();
        JsonNode dataNode = node.get("data");
        String  dataJson  = (dataNode == null || dataNode.isNull()) ? null : dataNode.asText();
        Instant ts        = Instant.parse(node.get("ts").asText());
        boolean committed = node.get("committed").asBoolean();
        return new WalEntry(lsn, op, coll, id, dataJson, ts, committed);
    }
}
