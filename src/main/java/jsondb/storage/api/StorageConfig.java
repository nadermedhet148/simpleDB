package jsondb.storage.api;

public class StorageConfig {
    private final String  storageType;   // "disk" | "sqlite"
    private final String  basePath;
    private final boolean syncOnWrite;
    private final long    walCheckpointIntervalMs;
    private final long    walMaxLogSizeMb;

    /** Defaults to disk backend. */
    public StorageConfig(String basePath, boolean syncOnWrite) {
        this("disk", basePath, syncOnWrite, 60_000, 10);
    }

    public StorageConfig(String storageType, String basePath, boolean syncOnWrite) {
        this(storageType, basePath, syncOnWrite, 60_000, 10);
    }

    public StorageConfig(String storageType, String basePath, boolean syncOnWrite,
                         long walCheckpointIntervalMs, long walMaxLogSizeMb) {
        this.storageType             = storageType;
        this.basePath                = basePath;
        this.syncOnWrite             = syncOnWrite;
        this.walCheckpointIntervalMs = walCheckpointIntervalMs;
        this.walMaxLogSizeMb         = walMaxLogSizeMb;
    }

    public String  getStorageType()           { return storageType; }
    public String  getBasePath()              { return basePath; }
    public boolean isSyncOnWrite()            { return syncOnWrite; }
    public long    getWalCheckpointIntervalMs() { return walCheckpointIntervalMs; }
    public long    getWalMaxLogSizeMb()       { return walMaxLogSizeMb; }
}
