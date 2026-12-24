package org.example.source;

import org.example.model.ProductDescription;

import java.util.concurrent.Semaphore;

public class LimitedCatalogService {
    private final CatalogService delegate;
    private final Semaphore permits;

    public LimitedCatalogService(CatalogService delegate, int limit) {
        this.delegate = delegate;
        this.permits = new Semaphore(limit);
    }

    public ProductDescription getProduct(long id) {
        try {
            permits.acquire();
            try {
                return delegate.getProduct(id);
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
