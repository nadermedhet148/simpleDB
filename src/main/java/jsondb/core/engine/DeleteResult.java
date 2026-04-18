package jsondb.core.engine;

public class DeleteResult {
    private final int deletedCount;

    public DeleteResult(int deletedCount) {
        this.deletedCount = deletedCount;
    }

    public int getDeletedCount() { return deletedCount; }
}
