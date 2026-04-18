package jsondb.storage.api;

public class DuplicateKeyException extends StorageException {
    public DuplicateKeyException(String id) {
        super("Duplicate key: " + id);
    }
}
