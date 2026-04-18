package jsondb;

import jsondb.storage.api.StorageConfig;

/** Runs the full integration suite against the disk storage backend. */
class IntegrationTest extends AbstractIntegrationTest {
    @Override StorageConfig storageConfig() { return new StorageConfig(DATA_DIR, false); }
    @Override int port() { return 15001; }
}
