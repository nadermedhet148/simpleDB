package jsondb.distributed.membership;

import jsondb.protocol.codec.Response;
import jsondb.protocol.wire.WireCodec;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Gossip-based cluster membership with SWIM-style failure detection.
 *
 * <p>Heartbeat loop (every {@code gossipIntervalMs}):
 * <ol>
 *   <li>Increment own version counter.</li>
 *   <li>Select K=3 random non-DEAD peers.</li>
 *   <li>Send each a {@code gossipSync} frame containing the full member table.</li>
 * </ol>
 *
 * <p>Failure detection loop (every {@code gossipIntervalMs}):
 * <ul>
 *   <li>No version advance for {@code suspectThresholdMs} → mark SUSPECT.</li>
 *   <li>No advance for {@code deadThresholdMs} → mark DEAD, remove from ring via listener.</li>
 *   <li>Resumed heartbeats (generation ≥ current) → restore to ALIVE.</li>
 * </ul>
 */
public class GossipMembership {

    private static final Logger LOG = Logger.getLogger(GossipMembership.class.getName());
    private static final int    K   = 3;   // gossip fan-out

    private final NodeAddress self;
    private final long        gossipIntervalMs;
    private final long        suspectThresholdMs;
    private final long        deadThresholdMs;

    /** Member table: nodeId → latest known state. */
    private final ConcurrentHashMap<String, NodeState> members  = new ConcurrentHashMap<>();
    /** Wall-clock time of the last observed version advance per node. */
    private final ConcurrentHashMap<String, Long>      lastSeen = new ConcurrentHashMap<>();

    private final List<MembershipListener> listeners = new CopyOnWriteArrayList<>();
    private final AtomicLong ownGeneration = new AtomicLong(1);
    private final AtomicLong ownVersion    = new AtomicLong(0);

    /** Seed addresses kept so the heartbeat can retry them if bootstrap failed. */
    private volatile List<NodeAddress> seedNodes = List.of();

    private ScheduledExecutorService scheduler;

    // ---- Listener interface ----

    public interface MembershipListener {
        void onNodeAlive(NodeAddress node);
        void onNodeSuspect(NodeAddress node);
        void onNodeDead(NodeAddress node);
    }

    // ---- Constructor ----

    public GossipMembership(NodeAddress self, long gossipIntervalMs,
                            long suspectThresholdMs, long deadThresholdMs) {
        this.self               = self;
        this.gossipIntervalMs   = gossipIntervalMs;
        this.suspectThresholdMs = suspectThresholdMs;
        this.deadThresholdMs    = deadThresholdMs;

        // Seed own entry
        members.put(self.id(), new NodeState(NodeState.Status.ALIVE, ownGeneration.get(), 0));
        lastSeen.put(self.id(), System.currentTimeMillis());
    }

    // ---- Lifecycle ----

    public void start() {
        scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "gossip-" + self.id());
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::heartbeat,
                gossipIntervalMs, gossipIntervalMs, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::detectFailures,
                gossipIntervalMs, gossipIntervalMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (scheduler != null) scheduler.shutdownNow();
    }

    /**
     * Connect to seed nodes and exchange member tables synchronously (best-effort).
     * Seeds are retained so the heartbeat loop can retry any that were unreachable
     * at bootstrap time (e.g. the seed was still loading data and not yet listening).
     */
    public void bootstrap(List<NodeAddress> seeds) {
        this.seedNodes = seeds.stream()
                .filter(s -> !s.id().equals(self.id()))
                .collect(Collectors.toList());
        GossipMessage msg = buildMessage();
        for (NodeAddress seed : this.seedNodes) {
            sendGossip(seed, msg);
        }
    }

    // ---- Public API ----

    public void addListener(MembershipListener l) { listeners.add(l); }
    public NodeAddress getSelf()                  { return self; }

    public List<NodeAddress> getAliveNodes() {
        return members.entrySet().stream()
                .filter(e -> e.getValue().isAlive())
                .map(e -> NodeAddress.parse(e.getKey()))
                .collect(Collectors.toList());
    }

    public List<Map<String, Object>> getClusterState() {
        List<Map<String, Object>> nodes = new ArrayList<>();
        long now = System.currentTimeMillis();
        members.forEach((id, state) -> {
            Map<String, Object> info = new HashMap<>();
            info.put("id", id);
            info.put("status", state.getStatus().name());
            info.put("generation", state.getGeneration());
            info.put("version", state.getVersion());
            info.put("lastSeenMs", lastSeen.getOrDefault(id, 0L));
            info.put("lagMs", Math.max(0, now - lastSeen.getOrDefault(id, now)));
            info.put("isSelf", id.equals(self.id()));
            nodes.add(info);
        });
        return nodes;
    }

    public Map<String, NodeState> getMembersCopy() { return new HashMap<>(members); }

    /**
     * Merges an incoming gossip message into the member table.
     * Called by {@link jsondb.distributed.handler.GossipHandler} on every received gossipSync.
     */
    public void merge(GossipMessage msg) {
        for (GossipMessage.MemberEntry entry : msg.getMembers()) {
            String id = entry.id();
            mergeEntry(id, entry.status(), entry.generation(), entry.version());
        }
    }

    // ---- Private ----

    private void mergeEntry(String id, NodeState.Status incomingStatus,
                            long incomingGen, long incomingVer) {
        NodeState current = members.get(id);

        boolean isNew         = (current == null);
        boolean higherGen     = !isNew && incomingGen > current.getGeneration();
        boolean sameGenHigherVer = !isNew && incomingGen == current.getGeneration()
                                          && incomingVer > current.getVersion();

        if (!isNew && !higherGen && !sameGenHigherVer) return;

        NodeState.Status newStatus;
        if (isNew || higherGen) {
            // New node or node restarted — always reset to ALIVE
            newStatus = NodeState.Status.ALIVE;
        } else {
            newStatus = incomingStatus;
        }

        NodeState newState = new NodeState(newStatus, incomingGen, incomingVer);
        NodeState prev     = members.put(id, newState);

        // Update last-seen timestamp whenever version advances
        lastSeen.put(id, System.currentTimeMillis());

        // Fire status-change listeners (skip self)
        if (!id.equals(self.id())) {
            NodeState.Status prevStatus = (prev != null) ? prev.getStatus() : null;
            if (prevStatus != newStatus) {
                NodeAddress addr = NodeAddress.parse(id);
                fireStatusChange(addr, newStatus, prevStatus == null);
            }
        }
    }

    private void fireStatusChange(NodeAddress addr, NodeState.Status status, boolean isNew) {
        switch (status) {
            case ALIVE   -> { if (!isNew) listeners.forEach(l -> l.onNodeAlive(addr));
                              else        listeners.forEach(l -> l.onNodeAlive(addr)); }
            case SUSPECT -> listeners.forEach(l -> l.onNodeSuspect(addr));
            case DEAD    -> listeners.forEach(l -> l.onNodeDead(addr));
        }
    }

    private void heartbeat() {
        try {
            // Bump own version
            long ver = ownVersion.incrementAndGet();
            members.put(self.id(), new NodeState(NodeState.Status.ALIVE, ownGeneration.get(), ver));
            lastSeen.put(self.id(), System.currentTimeMillis());

            GossipMessage msg = buildMessage();

            // Retry any seed that isn't yet ALIVE — handles the case where the seed's
            // TCP port wasn't open when bootstrap() ran (e.g. seed was still loading data).
            for (NodeAddress seed : seedNodes) {
                NodeState state = members.get(seed.id());
                if (state == null || state.getStatus() == NodeState.Status.DEAD) {
                    sendGossip(seed, msg);
                }
            }

            // Select K random non-DEAD non-self peers for normal fan-out
            List<String> candidates = members.keySet().stream()
                    .filter(id -> !id.equals(self.id())
                               && members.get(id).getStatus() != NodeState.Status.DEAD)
                    .collect(Collectors.toList());
            Collections.shuffle(candidates);
            for (int i = 0; i < Math.min(K, candidates.size()); i++) {
                sendGossip(NodeAddress.parse(candidates.get(i)), msg);
            }
        } catch (Exception e) {
            LOG.fine("Heartbeat error: " + e.getMessage());
        }
    }

    private void detectFailures() {
        long now = System.currentTimeMillis();
        members.forEach((id, state) -> {
            if (id.equals(self.id())) return;

            long elapsed = now - lastSeen.getOrDefault(id, 0L);
            NodeState.Status desired;
            if      (elapsed > deadThresholdMs)    desired = NodeState.Status.DEAD;
            else if (elapsed > suspectThresholdMs) desired = NodeState.Status.SUSPECT;
            else return;

            if (state.getStatus() != desired) {
                members.put(id, state.withStatus(desired));
                NodeAddress addr = NodeAddress.parse(id);
                if (desired == NodeState.Status.SUSPECT) {
                    LOG.info("Node SUSPECT: " + id + " (silent for " + elapsed + "ms)");
                    listeners.forEach(l -> l.onNodeSuspect(addr));
                } else {
                    LOG.info("Node DEAD: " + id + " (silent for " + elapsed + "ms)");
                    listeners.forEach(l -> l.onNodeDead(addr));
                }
            }
        });
    }

    private GossipMessage buildMessage() {
        List<GossipMessage.MemberEntry> entries = new ArrayList<>();
        members.forEach((id, s) ->
                entries.add(new GossipMessage.MemberEntry(id, s.getStatus(),
                                                          s.getGeneration(), s.getVersion())));
        return new GossipMessage(self.id(), entries);
    }

    /** Opens a short-lived TCP connection, sends gossipSync, and merges the ack member table. */
    void sendGossip(NodeAddress target, GossipMessage msg) {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress(target.host(), target.port()), 2000);
            sock.setSoTimeout(2000);
            byte[] payload = msg.toRequestBytes("gossip-" + System.nanoTime());
            WireCodec.writePayload(sock.getOutputStream(), payload);
            byte[] ackBytes = WireCodec.readPayload(sock.getInputStream());
            // The remote GossipHandler responds with its full member table — merge it so
            // this node immediately learns about all peers the seed knows, eliminating the
            // 1-second convergence window that causes QUORUM_FAILED on fast startups.
            try {
                Response ack = Response.decode(ackBytes);
                if (ack.isOk() && ack.getBody() != null) {
                    merge(GossipMessage.fromBody(ack.getBody()));
                }
            } catch (Exception e) {
                LOG.fine("Gossip ack merge from " + target.id() + " failed: " + e.getMessage());
            }
        } catch (IOException e) {
            LOG.fine("Gossip to " + target.id() + " failed: " + e.getMessage());
        }
    }
}
