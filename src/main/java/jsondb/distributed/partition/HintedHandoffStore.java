package jsondb.distributed.partition;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jsondb.distributed.membership.NodeAddress;
import jsondb.protocol.codec.Request;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

/**
 * Persists writes destined for unreachable nodes and delivers them upon recovery.
 * Hints are stored in the data directory under a "hints" folder, partitioned by target node ID.
 */
public class HintedHandoffStore {

    private static final Logger       LOG    = Logger.getLogger(HintedHandoffStore.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Path basePath;

    public HintedHandoffStore(String dataDir) {
        this.basePath = Path.of(dataDir, "hints");
        try {
            Files.createDirectories(this.basePath);
        } catch (IOException e) {
            LOG.severe("Failed to create hints directory: " + e.getMessage());
        }
    }
    
    /**
     * Returns metrics about pending hints.
     */
    public synchronized java.util.Map<String, Object> getMetrics() {
        java.util.Map<String, Object> metrics = new java.util.HashMap<>();
        long totalHints = 0;
        java.util.Map<String, Long> perNode = new java.util.HashMap<>();

        File[] nodeDirs = basePath.toFile().listFiles(File::isDirectory);
        if (nodeDirs != null) {
            for (File nodeDir : nodeDirs) {
                File[] hintFiles = nodeDir.listFiles((dir, name) -> name.endsWith(".json"));
                if (hintFiles != null) {
                    long count = hintFiles.length;
                    perNode.put(nodeDir.getName(), count);
                    totalHints += count;
                }
            }
        }
        
        metrics.put("totalPendingHints", totalHints);
        metrics.put("pendingHintsPerNode", perNode);
        return metrics;
    }

    /**
     * Stores a failed write request for a specific target node.
     */
    public synchronized void storeHint(NodeAddress targetNode, Request failedWrite) {
        Path nodePath = basePath.resolve(targetNode.id());
        try {
            Files.createDirectories(nodePath);
            Path hintFile = nodePath.resolve(failedWrite.getRequestId() + ".json");
            Files.write(hintFile, failedWrite.toBytes());
            LOG.fine("Stored hint for " + targetNode.id() + ": " + failedWrite.getRequestId());
        } catch (IOException e) {
            LOG.warning("Failed to store hint for " + targetNode.id() + ": " + e.getMessage());
        }
    }

    /**
     * Loads and deletes all hints stored for the given target node.
     */
    public synchronized List<Request> drainHints(NodeAddress targetNode) {
        Path nodePath = basePath.resolve(targetNode.id());
        List<Request> hints = new ArrayList<>();
        if (!Files.exists(nodePath)) return hints;

        File[] files = nodePath.toFile().listFiles((dir, name) -> name.endsWith(".json"));
        if (files == null) return hints;

        for (File file : files) {
            try {
                byte[] bytes = Files.readAllBytes(file.toPath());
                JsonNode root = MAPPER.readTree(bytes);
                
                String requestId = root.get("requestId").asText();
                String op = root.get("op").asText();
                String collection = root.path("collection").isMissingNode() ? null : root.get("collection").asText();
                JsonNode body = root.get("body");
                boolean forwarded = root.path("forwarded").asBoolean(false);

                hints.add(new Request(requestId, op, collection, body, forwarded));
                
                // Delete after reading
                Files.delete(file.toPath());
            } catch (IOException e) {
                LOG.warning("Failed to read/delete hint " + file.getName() + ": " + e.getMessage());
            }
        }
        
        // Try to delete the directory if empty
        nodePath.toFile().delete();
        
        if (!hints.isEmpty()) {
            LOG.info("Drained " + hints.size() + " hints for " + targetNode.id());
        }
        return hints;
    }
}
