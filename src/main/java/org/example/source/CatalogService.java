package org.example.source;

import org.example.model.ProductDescription;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class CatalogService {
    private final AtomicInteger calls = new AtomicInteger();

    public ProductDescription getProduct(long id) {
        calls.incrementAndGet();
        simulateDelay(80, 180);
        return new ProductDescription(id, "Товар " + id);
    }

    public int getCalls() {
        return calls.get();
    }

    public void resetCalls() {
        calls.set(0);
    }

    private void simulateDelay(int min, int max) {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextInt(min, max));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Запрос прерван", e);
        }
    }
}
