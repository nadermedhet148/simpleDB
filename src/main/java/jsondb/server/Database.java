package jsondb.server;

import jsondb.core.engine.CollectionEngine;
import jsondb.core.model.CollectionSchema;
import jsondb.core.schema.SchemaRegistry;
import jsondb.storage.api.StorageBackend;
import jsondb.storage.api.StorageConfig;
import jsondb.storage.api.StorageException;
import jsondb.storage.api.StorageFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Central coordinator for the database.
 * Manages collection lifecycle and holds the in-memory state.
 */
public class Database {
    private static final Logger LOG = Logger.getLogger(Database.class.getName());

    private final StorageConfig                 storageConfig;
    private final SchemaRegistry                registry = new SchemaRegistry();
    private final Map<String, CollectionEngine> engines  = new ConcurrentHashMap<>();
    private final Map<String, StorageBackend>   backends = new ConcurrentHashMap<>();
    private final ScheduledExecutorService      scheduler;
    private final long                          startTime;

    public Database(StorageConfig storageConfig) {
        this.storageConfig = storageConfig;
        this.startTime = System.currentTimeMillis();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "database-maintenance");
            t.setDaemon(true);
            return t;
        });

        long interval = storageConfig.getWalCheckpointIntervalMs();
        scheduler.scheduleAtFixedRate(this::checkpointAll, interval, interval, TimeUnit.MILLISECONDS);
    }

    /**
     * Discovers and loads all previously persisted collections.
     */
    public void loadExisting() {
        try {
            for (String name : StorageFactory.listCollections(storageConfig)) {
                try {
                    StorageBackend backend = StorageFactory.create(storageConfig);
                    backend.open(name, storageConfig);

                    Optional<CollectionSchema> schema = backend.loadSchema();
                    if (schema.isPresent()) {
                        registry.register(schema.get());
                        engines.put(name, new CollectionEngine(backend, schema.get()));
                        backends.put(name, backend);
                        LOG.info("Loaded collection: " + name);
                    } else {
                        backend.close();
                    }
                } catch (StorageException e) {
                    LOG.warning("Failed to load collection " + name + ": " + e.getMessage());
                }
            }
        } catch (StorageException e) {
            LOG.warning("Could not list existing collections: " + e.getMessage());
        }
    }

    public void createCollection(String name, CollectionSchema schema) throws StorageException {
        if (registry.exists(name)) {
            throw new StorageException("Collection already exists: " + name);
        }
        StorageBackend backend = StorageFactory.create(storageConfig);
        backend.open(name, storageConfig);
        backend.saveSchema(schema);

        registry.register(schema);
        backends.put(name, backend);
        engines.put(name, new CollectionEngine(backend, schema));
        LOG.info("Created collection: " + name);
    }

    public void dropCollection(String name) throws StorageException {
        if (!registry.exists(name)) {
            throw new StorageException("Collection not found: " + name);
        }
        StorageBackend backend = backends.remove(name);
        engines.remove(name);
        registry.unregister(name);
        backend.drop();
        LOG.info("Dropped collection: " + name);
    }

    public CollectionEngine getEngine(String collection) throws StorageException {
        CollectionEngine engine = engines.get(collection);
        if (engine == null) throw new StorageException("Collection not found: " + collection);
        return engine;
    }

    public Set<String> listCollections() {
        return registry.listCollections();
    }

    public void checkpointAll() {
        long maxSizeBytes = storageConfig.getWalMaxLogSizeMb() * 1024 * 1024;
        backends.forEach((name, backend) -> {
            try {
                Map<String, Object> metrics = backend.getMetrics();
                long size = (long) metrics.getOrDefault("walSize", 0L);

                // Always checkpoint on timer, but also check if size threshold exceeded
                if (size > maxSizeBytes || size > 0) {
                    LOG.info("Checkpointing " + name + " (WAL size: " + size + ")");
                    backend.checkpoint();
                }
            } catch (StorageException e) {
                LOG.warning("Failed to checkpoint collection " + name + ": " + e.getMessage());
            }
        });
    }

    public Map<String, Object> getGlobalMetrics() {
        Map<String, Object> metrics = new java.util.HashMap<>();
        metrics.put("collections", listCollections().size());
        metrics.put("storageBackend", storageConfig.getStorageType());
        metrics.put("uptimeMs", System.currentTimeMillis() - startTime);

        long totalWalSize = 0;
        long totalDocs = 0;
        Map<String, Object> backendMetrics = new java.util.HashMap<>();
        
        for (Map.Entry<String, StorageBackend> entry : backends.entrySet()) {
            String name = entry.getKey();
            StorageBackend backend = entry.getValue();
            Map<String, Object> bMetrics = new java.util.HashMap<>(backend.getMetrics());
            
            long docCount = 0;
            try {
                docCount = backend.findAll().size();
                totalDocs += docCount;
            } catch (StorageException ignored) {}
            
            bMetrics.put("documentCount", docCount);
            backendMetrics.put(name, bMetrics);
            
            totalWalSize += (long) bMetrics.getOrDefault("walSize", 0L);
        }
        metrics.put("totalDocuments", totalDocs);
        metrics.put("totalWalSizeBytes", totalWalSize);
        metrics.put("collectionMetrics", backendMetrics);
        return metrics;
    }

    public void close() {
        scheduler.shutdown();
        backends.values().forEach(b -> {
            try { b.close(); } catch (StorageException e) { /* best-effort */ }
        });
    }
}
