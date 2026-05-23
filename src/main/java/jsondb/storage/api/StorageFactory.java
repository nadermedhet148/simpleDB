package jsondb.storage.api;

import jsondb.storage.disk.DiskStorageBackend;
import jsondb.storage.sqlite.SQLiteStorageBackend;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Creates storage backends and lists existing collections based on the configured storage type.
 */
public class StorageFactory {

    private StorageFactory() {}

    /** Instantiates (but does not open) the correct backend for the given config. */
    public static StorageBackend create(StorageConfig config) {
        return switch (config.getStorageType()) {
            case "disk"   -> new DiskStorageBackend();
            case "sqlite" -> new SQLiteStorageBackend();
            default       -> throw new IllegalArgumentException("Unknown storage type: " + config.getStorageType());
        };
    }

    /**
     * Returns the names of all collections persisted under the given config.
     * For disk: scans subdirectories of basePath.
     * For sqlite: queries the _schemas table.
     */
    public static List<String> listCollections(StorageConfig config) throws StorageException {
        return switch (config.getStorageType()) {
            case "disk"   -> listDiskCollections(config);
            case "sqlite" -> SQLiteStorageBackend.listCollections(config);
            default       -> throw new StorageException("Unknown storage type: " + config.getStorageType());
        };
    }

    private static List<String> listDiskCollections(StorageConfig config) throws StorageException {
        var dataDir = Paths.get(config.getBasePath());
        if (!Files.isDirectory(dataDir)) return List.of();
        try (Stream<java.nio.file.Path> entries = Files.list(dataDir)) {
            return entries.filter(Files::isDirectory)
                          .map(p -> p.getFileName().toString())
                          .filter(name -> !name.equals("hints"))
                          .collect(Collectors.toList());
        } catch (IOException e) {
            throw new StorageException("Failed to list disk collections", e);
        }
    }
}
