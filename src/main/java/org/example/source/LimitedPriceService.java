package org.example.source;

import org.example.model.ProductPrice;

import java.util.concurrent.Semaphore;

public class LimitedPriceService {
    private final PriceService delegate;
    private final Semaphore permits;

    public LimitedPriceService(PriceService delegate, int limit) {
        this.delegate = delegate;
        this.permits = new Semaphore(limit);
    }

    public ProductPrice getPrice(long id) {
        try {
            permits.acquire();
            try {
                return delegate.getPrice(id);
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
