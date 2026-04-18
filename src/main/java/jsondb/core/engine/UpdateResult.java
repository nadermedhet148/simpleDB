package jsondb.core.engine;

public class UpdateResult {
    private final int matchedCount;
    private final int modifiedCount;

    public UpdateResult(int matchedCount, int modifiedCount) {
        this.matchedCount  = matchedCount;
        this.modifiedCount = modifiedCount;
    }

    public int getMatchedCount()  { return matchedCount; }
    public int getModifiedCount() { return modifiedCount; }
}
