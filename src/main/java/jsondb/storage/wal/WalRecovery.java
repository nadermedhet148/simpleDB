package jsondb.storage.wal;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.logging.Logger;

/**
 * Replays uncommitted WAL entries on startup to guarantee crash safety.
 *
 * Called by {@code DiskStorageBackend.open()} before the node begins accepting
 * requests.  After recovery completes the WAL is checkpointed so subsequent
 * startups skip already-committed entries.
 */
public class WalRecovery {

    private static final Logger LOG    = Logger.getLogger(WalRecovery.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * @param walFile      path to {@code wal/wal.log}
     * @param checkpointFile path to {@code wal/checkpoint}
     * @param documentsDir path to the {@code documents/} directory for this collection
     */
    public void recover(Path walFile, Path checkpointFile, Path documentsDir) {
        if (!Files.exists(walFile)) return; // fresh collection — nothing to recover

        try {
            List<String> lines = Files.readAllLines(walFile, StandardCharsets.UTF_8);

            // Group entries by LSN
            Map<Long, WalEntry> intents  = new LinkedHashMap<>();
            Set<Long>           commits  = new HashSet<>();

            for (String line : lines) {
                if (line.isBlank()) continue;
                try {
                    WalEntry entry = WalEntry.fromJson(line);
                    if (entry.isCommitted()) {
                        commits.add(entry.getLsn());
                    } else {
                        intents.put(entry.getLsn(), entry);
                    }
                } catch (Exception e) {
                    LOG.warning("Skipping malformed WAL line: " + line);
                }
            }

            // Find LSNs with intent but no commit — these need to be re-applied
            List<WalEntry> toRecover = new ArrayList<>();
            for (Map.Entry<Long, WalEntry> e : intents.entrySet()) {
                if (!commits.contains(e.getKey())) {
                    toRecover.add(e.getValue());
                }
            }

            if (toRecover.isEmpty()) {
                // Nothing to recover — still checkpoint to keep the WAL tidy
                long lastCommitted = commits.isEmpty() ? 0L
                        : commits.stream().max(Long::compare).orElse(0L);
                if (lastCommitted > 0) {
                    checkpoint(walFile, checkpointFile, lastCommitted, lines,
                               intents, commits);
                }
                return;
            }

            LOG.info("WAL recovery: re-applying " + toRecover.size() + " uncommitted entry/entries");

            // Re-apply each uncommitted entry
            List<String> commitLines = new ArrayList<>();
            for (WalEntry entry : toRecover) {
                reApply(entry, documentsDir);
                WalEntry committed = entry.asCommitted();
                commitLines.add(committed.toJson());
                commits.add(entry.getLsn());
                LOG.info("WAL recovered: lsn=" + entry.getLsn()
                        + " op=" + entry.getOp() + " id=" + entry.getId());
            }

            // Append commit records to WAL
            try (var out = Files.newBufferedWriter(walFile,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.APPEND)) {
                for (String line : commitLines) {
                    out.write(line);
                    out.newLine();
                }
                out.flush();
            }

            long lastCommitted = commits.stream().max(Long::compare).orElse(0L);

            // Reload lines list to include newly written commit records
            List<String> updatedLines = Files.readAllLines(walFile, StandardCharsets.UTF_8);
            checkpoint(walFile, checkpointFile, lastCommitted, updatedLines,
                       intents, commits);

        } catch (IOException e) {
            LOG.severe("WAL recovery failed: " + e.getMessage());
            // Continue startup — better to serve stale data than refuse to start
        }
    }

    // ---- Helpers ----

    private void reApply(WalEntry entry, Path documentsDir) throws IOException {
        switch (entry.getOp()) {
            case "insert", "update" -> {
                if (entry.getDataJson() == null) return;
                String safeId = entry.getId().replaceAll("[^a-zA-Z0-9_\\-.]", "_");
                Path target   = documentsDir.resolve(safeId + ".json");
                Path tmp      = documentsDir.resolve(safeId + ".json.tmp");
                Files.writeString(tmp, entry.getDataJson(),
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                Files.move(tmp, target,
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
            case "delete" -> {
                String safeId = entry.getId().replaceAll("[^a-zA-Z0-9_\\-.]", "_");
                Files.deleteIfExists(documentsDir.resolve(safeId + ".json"));
            }
            default -> LOG.warning("Unknown WAL op during recovery: " + entry.getOp());
        }
    }

    /**
     * Truncates the WAL to only entries with LSN &gt; {@code upToLsn} and writes
     * the checkpoint marker file.
     */
    private void checkpoint(Path walFile, Path checkpointFile, long upToLsn,
                             List<String> existingLines,
                             Map<Long, WalEntry> intents, Set<Long> commits) throws IOException {
        // Keep only committed entries with LSN > upToLsn (for the replication feed)
        List<String> keep = new ArrayList<>();
        for (String line : existingLines) {
            if (line.isBlank()) continue;
            try {
                WalEntry e = WalEntry.fromJson(line);
                if (e.isCommitted() && e.getLsn() > upToLsn) {
                    keep.add(line);
                }
                // intent entries whose LSN > upToLsn also kept if not committed
                // (edge case: shouldn't happen after recovery, but be safe)
                if (!e.isCommitted() && !commits.contains(e.getLsn()) && e.getLsn() > upToLsn) {
                    keep.add(line);
                }
            } catch (Exception ignored) {}
        }

        Path tmp = walFile.resolveSibling("wal.log.tmp");
        Files.write(tmp, keep, StandardCharsets.UTF_8);
        Files.move(tmp, walFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        Files.writeString(checkpointFile, Long.toString(upToLsn), StandardCharsets.UTF_8);

        LOG.info("WAL checkpointed up to LSN " + upToLsn);
    }
}
