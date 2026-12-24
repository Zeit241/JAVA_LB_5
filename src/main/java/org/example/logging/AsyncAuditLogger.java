package org.example.logging;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class AsyncAuditLogger {
    private final BlockingQueue<AuditEvent> queue = new ArrayBlockingQueue<>(1000);
    private final AtomicInteger dropped = new AtomicInteger();
    private final Path logFile = Path.of("audit.log");
    private final Thread consumer;
    private volatile boolean running = true;

    public AsyncAuditLogger() {
        try {
            Files.writeString(logFile, "");
        } catch (IOException e) {
            throw new IllegalStateException("Не удалось создать журнал", e);
        }
        consumer = new Thread(this::consume, "audit-logger");
        consumer.start();
    }

    public void log(AuditEvent event) {
        if (!queue.offer(event)) {
            dropped.incrementAndGet();
        }
    }

    public int getDropped() {
        return dropped.get();
    }

    public void stop() {
        running = false;
        consumer.interrupt();
        try {
            consumer.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        AuditEvent event;
        while ((event = queue.poll()) != null) {
            writeToLog(event);
        }
    }

    private void consume() {
        while (running || !queue.isEmpty()) {
            try {
                AuditEvent event = queue.poll(100, TimeUnit.MILLISECONDS);
                if (event != null) {
                    writeToLog(event);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        AuditEvent event;
        while ((event = queue.poll()) != null) {
            writeToLog(event);
        }
    }

    private void writeToLog(AuditEvent event) {
        String line = event.time() + " id=" + event.requestId()
                + " status=" + event.status()
                + " " + event.details()
                + System.lineSeparator();
        try {
            Files.writeString(logFile, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.out.println("Не удалось записать событие аудита");
        }
    }
}
