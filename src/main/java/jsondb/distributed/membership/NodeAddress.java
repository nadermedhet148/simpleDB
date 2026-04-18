package jsondb.distributed.membership;

/**
 * Identifies a cluster node by host and port.
 * The canonical string form {@code "host:port"} is used as the node ID everywhere.
 */
public record NodeAddress(String host, int port) {

    public String id() { return host + ":" + port; }

    public static NodeAddress parse(String id) {
        int colon = id.lastIndexOf(':');
        if (colon < 0) throw new IllegalArgumentException("Invalid node address: " + id);
        return new NodeAddress(id.substring(0, colon), Integer.parseInt(id.substring(colon + 1)));
    }

    @Override
    public String toString() { return id(); }
}
