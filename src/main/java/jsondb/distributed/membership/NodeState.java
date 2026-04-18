package jsondb.distributed.membership;

/**
 * Immutable snapshot of a single node's membership state.
 *
 * <ul>
 *   <li>{@code generation} — incremented each time the node restarts (used to detect reboots)</li>
 *   <li>{@code version}    — monotonically incremented on every heartbeat tick</li>
 * </ul>
 */
public class NodeState {

    public enum Status { ALIVE, SUSPECT, DEAD, LEAVING, LEFT }

    private final Status status;
    private final long   generation;
    private final long   version;

    public NodeState(Status status, long generation, long version) {
        this.status     = status;
        this.generation = generation;
        this.version    = version;
    }

    public Status getStatus()     { return status; }
    public long   getGeneration() { return generation; }
    public long   getVersion()    { return version; }
    public boolean isAlive()      { return status == Status.ALIVE; }

    public NodeState withStatus(Status newStatus) {
        return new NodeState(newStatus, generation, version);
    }

    @Override
    public String toString() {
        return status + "(gen=" + generation + ",v=" + version + ")";
    }
}
