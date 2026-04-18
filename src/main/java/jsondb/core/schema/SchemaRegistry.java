package jsondb.core.schema;

import jsondb.core.model.CollectionSchema;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SchemaRegistry {
    private final Map<String, CollectionSchema> cache = new ConcurrentHashMap<>();

    public void register(CollectionSchema schema) {
        cache.put(schema.getCollectionName(), schema);
    }

    public void unregister(String collectionName) {
        cache.remove(collectionName);
    }

    public Optional<CollectionSchema> getSchema(String collectionName) {
        return Optional.ofNullable(cache.get(collectionName));
    }

    public boolean exists(String collectionName) {
        return cache.containsKey(collectionName);
    }

    public Set<String> listCollections() {
        return cache.keySet();
    }
}
