package org.example.cache;

import org.example.model.ProductInfo;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class ProductCache {
    private record Entry(ProductInfo value, Instant createdAt) {}

    private final ConcurrentHashMap<Long, Entry> data = new ConcurrentHashMap<>();
    private final Duration ttl = Duration.ofSeconds(30);
    private final AtomicInteger hits = new AtomicInteger();
    private final AtomicInteger misses = new AtomicInteger();

    public Optional<ProductInfo> get(long id) {
        Entry entry = data.get(id);
        if (entry == null) {
            misses.incrementAndGet();
            return Optional.empty();
        }
        if (entry.createdAt().plus(ttl).isBefore(Instant.now())) {
            data.remove(id, entry);
            misses.incrementAndGet();
            return Optional.empty();
        }
        hits.incrementAndGet();
        return Optional.of(entry.value());
    }

    public void put(ProductInfo info) {
        data.put(info.productId(), new Entry(info, Instant.now()));
    }

    public int getHits() {
        return hits.get();
    }

    public int getMisses() {
        return misses.get();
    }

    public void resetStats() {
        hits.set(0);
        misses.set(0);
    }

    public void clear() {
        data.clear();
        resetStats();
    }
}
