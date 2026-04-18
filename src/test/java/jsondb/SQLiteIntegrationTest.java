package jsondb;

import jsondb.storage.api.StorageConfig;

/** Runs the full integration suite against the SQLite storage backend. */
class SQLiteIntegrationTest extends AbstractIntegrationTest {
    @Override StorageConfig storageConfig() { return new StorageConfig("sqlite", DATA_DIR, false); }
    @Override int port() { return 15003; }
}
