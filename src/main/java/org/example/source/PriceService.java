package org.example.source;

import org.example.model.ProductPrice;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class PriceService {
    private final AtomicInteger calls = new AtomicInteger();

    public ProductPrice getPrice(long id) {
        calls.incrementAndGet();
        simulateDelay(50, 150);
        return new ProductPrice(id, 100 + id * 1.5);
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
