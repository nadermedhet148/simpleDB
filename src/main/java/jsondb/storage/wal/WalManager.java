package jsondb.storage.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages a single {@code wal.log} file for one collection.
 *
 * All mutating methods ({@link #append}, {@link #commit}, {@link #checkpoint}) are
 * synchronized — WAL writes are serialized but the rest of the storage stack remains
 * concurrent.
 *
 * A sibling {@code checkpoint} file persists the highest checkpointed LSN so that
 * {@link #nextLsn} is correctly restored after a checkpoint + restart cycle.
 */
public class WalManager implements AutoCloseable {

    private final Path walFile;
    private final Path checkpointFile;

    private final AtomicLong nextLsn;
    private volatile long lastCommittedLsn;

    // pending: intent written, commit not yet written
    private final Map<Long, WalEntry>          pending   = new HashMap<>();
    // committed: in-memory history for replication feed
    private final TreeMap<Long, WalEntry>      committed = new TreeMap<>();

    private FileChannel channel;

    public WalManager(Path walFile) throws IOException {
        this.walFile        = walFile;
        this.checkpointFile = walFile.resolveSibling("checkpoint");
        Files.createDirectories(walFile.getParent());

        long startLsn = loadExisting();
        this.nextLsn = new AtomicLong(startLsn);
        this.channel = openChannel();
    }

    // ---- Public API ----

    /**
     * Appends an intent entry to the WAL and returns the assigned LSN.
     * Must be followed by {@link #commit(long)} after the document write succeeds.
     */
    public synchronized long append(String op, String collection,
                                    String id, String dataJson) throws IOException {
        long lsn = nextLsn.getAndIncrement();
        WalEntry entry = new WalEntry(lsn, op, collection, id, dataJson, Instant.now(), false);
        pending.put(lsn, entry);
        writeLine(entry.toJson());
        return lsn;
    }

    /** Marks the given LSN as committed and appends the commit record to the WAL. */
    public synchronized void commit(long lsn) throws IOException {
        WalEntry entry = pending.remove(lsn);
        if (entry == null) return;
        WalEntry c = entry.asCommitted();
        writeLine(c.toJson());
        committed.put(lsn, c);
        if (lsn > lastCommittedLsn) lastCommittedLsn = lsn;
    }

    /** Returns the highest committed LSN, or {@code -1} if nothing has been committed. */
    public synchronized long lastCommittedLsn() {
        return lastCommittedLsn;
    }

    /** Returns the size of the WAL file in bytes. */
    public synchronized long getLogSize() {
        try {
            return Files.size(walFile);
        } catch (IOException e) {
            return -1L;
        }
    }

    /**
     * Returns all committed entries with {@code LSN > fromLsn}.
     * Used by Phase 4 replication to stream the WAL tail to a lagging replica.
     */
    public synchronized List<WalEntry> committedEntriesSince(long fromLsn) {
        return new ArrayList<>(committed.tailMap(fromLsn, false).values());
    }

    /**
     * Truncates committed entries with {@code LSN ≤ upToLsn} from the log file
     * and writes a checkpoint marker so {@link #nextLsn} survives a restart.
     */
    public synchronized void checkpoint(long upToLsn) throws IOException {
        // Entries to keep in the new WAL file
        List<String> keep = new ArrayList<>();
        committed.tailMap(upToLsn, false).values().forEach(e -> keep.add(e.toJson()));
        pending.values().forEach(e -> keep.add(e.toJson()));

        // Atomically replace wal.log
        Path tmp = walFile.resolveSibling("wal.log.tmp");
        Files.write(tmp, keep, StandardCharsets.UTF_8);
        channel.close();
        Files.move(tmp, walFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        channel = openChannel();

        // Persist checkpoint LSN so nextLsn survives a full-truncation restart
        Files.writeString(checkpointFile, Long.toString(upToLsn), StandardCharsets.UTF_8);

        // Trim in-memory history
        committed.headMap(upToLsn, true).clear();
    }

    @Override
    public synchronized void close() throws IOException {
        channel.close();
    }

    // ---- Initialisation helpers ----

    /** Reads existing WAL + checkpoint file; returns the LSN to start from. */
    private long loadExisting() throws IOException {
        long checkpointLsn = readCheckpointLsn();
        this.lastCommittedLsn = checkpointLsn;
        long maxLsn = checkpointLsn;

        if (!Files.exists(walFile)) return checkpointLsn + 1;

        for (String line : Files.readAllLines(walFile, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            try {
                WalEntry entry = WalEntry.fromJson(line);
                if (entry.isCommitted()) {
                    committed.put(entry.getLsn(), entry);
                    if (entry.getLsn() > lastCommittedLsn) lastCommittedLsn = entry.getLsn();
                }
                if (entry.getLsn() > maxLsn) maxLsn = entry.getLsn();
            } catch (Exception ignored) { /* skip malformed lines */ }
        }
        return maxLsn + 1;
    }

    private long readCheckpointLsn() throws IOException {
        if (!Files.exists(checkpointFile)) return -1L;
        try {
            return Long.parseLong(Files.readString(checkpointFile, StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    // ---- Write helpers ----

    private void writeLine(String json) throws IOException {
        byte[]     bytes = (json + "\n").getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf   = ByteBuffer.wrap(bytes);
        while (buf.hasRemaining()) channel.write(buf);
        channel.force(false); // fdatasync — ensures data reaches storage before returning
    }

    private FileChannel openChannel() throws IOException {
        return FileChannel.open(walFile, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
