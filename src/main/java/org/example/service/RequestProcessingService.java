package org.example.service;

import org.example.aggregator.ProductAggregator;
import org.example.cache.ProductCache;
import org.example.logging.AsyncAuditLogger;
import org.example.model.ProductRequest;
import org.example.source.CatalogService;
import org.example.source.LimitedCatalogService;
import org.example.source.LimitedPriceService;
import org.example.source.LimitedStockService;
import org.example.source.PriceService;
import org.example.source.StockService;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class RequestProcessingService {
    private final CatalogService catalogService = new CatalogService();
    private final PriceService priceService = new PriceService();
    private final StockService stockService = new StockService();
    private final ProductCache cache = new ProductCache();
    private final AsyncAuditLogger logger = new AsyncAuditLogger();

    public void run(String mode, int requestCount, int limit, boolean useCache, boolean repeatIds) {
        LimitedCatalogService catalog = new LimitedCatalogService(catalogService, limit);
        LimitedPriceService prices = new LimitedPriceService(priceService, limit);
        LimitedStockService stock = new LimitedStockService(stockService, limit);
        ProductAggregator aggregator = new ProductAggregator(catalog, prices, stock, cache, logger, useCache);

        catalog.resetCalls();
        prices.resetCalls();
        stock.resetCalls();
        cache.clear();

        List<ProductRequest> requests = new ArrayList<>();
        for (int i = 1; i <= requestCount; i++) {
            long id = repeatIds ? (i % 5) + 1 : i;
            requests.add(new ProductRequest(id));
        }

        long started = System.nanoTime();
        int success = 0;
        int errors = 0;
        double totalRequestMs = 0;

        if (mode.equals("sequential")) {
            for (ProductRequest request : requests) {
                long oneStarted = System.nanoTime();
                try {
                    aggregator.aggregateSequentially(request.productId());
                    success++;
                } catch (RuntimeException e) {
                    errors++;
                }
                totalRequestMs += (System.nanoTime() - oneStarted) / 1_000_000.0;
            }
        } else {
            ExecutorService requestExecutor;
            ExecutorService sourceExecutor;
            if (mode.equals("virtual")) {
                requestExecutor = Executors.newVirtualThreadPerTaskExecutor();
                sourceExecutor = requestExecutor;
            } else {
                requestExecutor = Executors.newFixedThreadPool(20);
                sourceExecutor = Executors.newFixedThreadPool(20);
            }

            try {
                List<Future<Double>> futures = new ArrayList<>();
                for (ProductRequest request : requests) {
                    futures.add(requestExecutor.submit(() -> {
                        long oneStarted = System.nanoTime();
                        aggregator.aggregateParallel(request.productId(), sourceExecutor);
                        return (System.nanoTime() - oneStarted) / 1_000_000.0;
                    }));
                }
                for (Future<Double> future : futures) {
                    try {
                        totalRequestMs += future.get();
                        success++;
                    } catch (ExecutionException e) {
                        errors++;
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        errors++;
                    }
                }
            } finally {
                requestExecutor.shutdown();
                if (sourceExecutor != requestExecutor) {
                    sourceExecutor.shutdown();
                }
                try {
                    requestExecutor.awaitTermination(1, TimeUnit.MINUTES);
                    if (sourceExecutor != requestExecutor) {
                        sourceExecutor.awaitTermination(1, TimeUnit.MINUTES);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        double millis = (System.nanoTime() - started) / 1_000_000.0;
        double seconds = millis / 1000.0;
        double avg = success + errors == 0 ? 0 : totalRequestMs / (success + errors);
        double rps = seconds == 0 ? 0 : (success + errors) / seconds;

        System.out.println("Режим: " + mode);
        System.out.println("Запросов: " + requestCount);
        System.out.println("Лимит источника: " + limit);
        System.out.println("Кэш: " + (useCache ? "вкл" : "выкл"));
        System.out.printf("Общее время: %.2f мс%n", millis);
        System.out.printf("Среднее время ответа: %.2f мс%n", avg);
        System.out.println("Успешные запросы: " + success);
        System.out.println("Ошибки: " + errors);
        System.out.printf("Запросов/с: %.2f%n", rps);
        System.out.println("Обращений к каталогу: " + catalog.getCalls());
        System.out.println("Обращений к ценам: " + prices.getCalls());
        System.out.println("Обращений к складу: " + stock.getCalls());
        if (useCache) {
            System.out.println("Попадания в кэш: " + cache.getHits());
            System.out.println("Промахи кэша: " + cache.getMisses());
        }
        System.out.println("Отброшено событий аудита: " + logger.getDropped());
        System.out.println();
    }

    public void runCpuTest(int taskCount) {
        int[] values = new int[1_000_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }

        System.out.println("CPU-bound тест, задач: " + taskCount);
        runCpuMode("platform", 4, values, false);
        runCpuMode("virtual", 4, values, false);
        runCpuMode("platform", taskCount, values, true);
        runCpuMode("virtual", taskCount, values, true);
    }

    private void runCpuMode(String mode, int taskCount, int[] values, boolean print) {
        ExecutorService executor = mode.equals("virtual")
                ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());

        long started = System.nanoTime();
        List<Future<Long>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < taskCount; i++) {
                futures.add(executor.submit(() -> calculateChecksum(values)));
            }
            for (Future<Long> future : futures) {
                try {
                    future.get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (ExecutionException e) {
                    System.out.println("Ошибка CPU задачи");
                }
            }
        } finally {
            executor.shutdown();
        }
        double millis = (System.nanoTime() - started) / 1_000_000.0;
        if (print) {
            System.out.printf("%s потоки: %.2f мс%n", mode, millis);
        }
    }

    public long calculateChecksum(int[] values) {
        long checksum = 0;
        for (int value : values) {
            checksum = checksum * 31 + value;
        }
        return checksum;
    }

    public void shutdown() {
        logger.stop();
    }
}
