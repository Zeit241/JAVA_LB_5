package org.example.source;

import java.util.concurrent.Semaphore;

public class LimitedStockService {
    private final StockService delegate;
    private final Semaphore permits;

    public LimitedStockService(StockService delegate, int limit) {
        this.delegate = delegate;
        this.permits = new Semaphore(limit);
    }

    public int getStock(long id) {
        try {
            permits.acquire();
            try {
                return delegate.getStock(id);
            } finally {
                permits.release();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Запрос прерван", e);
        }
    }

    public int getCalls() {
        return delegate.getCalls();
    }

    public void resetCalls() {
        delegate.resetCalls();
    }
}
