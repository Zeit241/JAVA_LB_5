package org.example.aggregator;

import org.example.cache.ProductCache;
import org.example.logging.AsyncAuditLogger;
import org.example.logging.AuditEvent;
import org.example.model.ProductDescription;
import org.example.model.ProductInfo;
import org.example.model.ProductPrice;
import org.example.source.LimitedCatalogService;
import org.example.source.LimitedPriceService;
import org.example.source.LimitedStockService;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class ProductAggregator {
    private final LimitedCatalogService catalog;
    private final LimitedPriceService prices;
    private final LimitedStockService stock;
    private final ProductCache cache;
    private final AsyncAuditLogger logger;
    private final boolean useCache;

    public ProductAggregator(LimitedCatalogService catalog,
                             LimitedPriceService prices,
                             LimitedStockService stock,
                             ProductCache cache,
                             AsyncAuditLogger logger,
                             boolean useCache) {
        this.catalog = catalog;
        this.prices = prices;
        this.stock = stock;
        this.cache = cache;
        this.logger = logger;
        this.useCache = useCache;
    }

    public ProductInfo aggregateSequentially(long id) {
        ProductInfo cached = findInCache(id);
        if (cached != null) {
            return cached;
        }

        try {
            ProductDescription description = catalog.getProduct(id);
            ProductPrice price = prices.getPrice(id);
            int available = stock.getStock(id);
            ProductInfo info = new ProductInfo(id, description.name(), price.value(), available);
            saveAndLog(info, "OK", "последовательно");
            return info;
        } catch (RuntimeException e) {
            logger.log(new AuditEvent(id, Instant.now(), "ERROR", e.getMessage()));
            throw e;
        }
    }

    public ProductInfo aggregateParallel(long id, ExecutorService executor) {
        ProductInfo cached = findInCache(id);
        if (cached != null) {
            return cached;
        }

        Future<ProductDescription> nameFuture = executor.submit(() -> catalog.getProduct(id));
        Future<ProductPrice> priceFuture = executor.submit(() -> prices.getPrice(id));
        Future<Integer> stockFuture = executor.submit(() -> stock.getStock(id));

        try {
            ProductDescription description = nameFuture.get(5, TimeUnit.MINUTES);
            ProductPrice price = priceFuture.get(5, TimeUnit.MINUTES);
            int available = stockFuture.get(5, TimeUnit.MINUTES);
            ProductInfo info = new ProductInfo(id, description.name(), price.value(), available);
            saveAndLog(info, "OK", "параллельно");
            return info;
        } catch (TimeoutException e) {
            cancelAll(nameFuture, priceFuture, stockFuture);
            logger.log(new AuditEvent(id, Instant.now(), "TIMEOUT", "превышено время ожидания"));
            throw new IllegalStateException("Таймаут запроса " + id, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cancelAll(nameFuture, priceFuture, stockFuture);
            logger.log(new AuditEvent(id, Instant.now(), "ERROR", "запрос прерван"));
            throw new IllegalStateException("Запрос прерван", e);
        } catch (ExecutionException e) {
            cancelAll(nameFuture, priceFuture, stockFuture);
            logger.log(new AuditEvent(id, Instant.now(), "ERROR", e.getMessage()));
            throw new IllegalStateException("Ошибка источника", e);
        }
    }

    private ProductInfo findInCache(long id) {
        if (!useCache) {
            return null;
        }
        Optional<ProductInfo> cached = cache.get(id);
        if (cached.isPresent()) {
            logger.log(new AuditEvent(id, Instant.now(), "CACHE", "взято из кэша"));
            return cached.get();
        }
        return null;
    }

    private void saveAndLog(ProductInfo info, String status, String details) {
        if (useCache) {
            cache.put(info);
        }
        logger.log(new AuditEvent(info.productId(), Instant.now(), status, details));
    }

    private void cancelAll(Future<?> nameFuture, Future<?> priceFuture, Future<?> stockFuture) {
        nameFuture.cancel(true);
        priceFuture.cancel(true);
        stockFuture.cancel(true);
    }
}
