package jsondb.storage.api;

public class StorageException extends Exception {
    public StorageException(String message)                  { super(message); }
    public StorageException(String message, Throwable cause) { super(message, cause); }
}
