package org.example.source;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class StockService {
    private final AtomicInteger calls = new AtomicInteger();

    public int getStock(long id) {
        calls.incrementAndGet();
        simulateDelay(100, 200);
        return (int) (id % 40 + 1);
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
