package com.study.messageconnect.inventory;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class InventoryMetrics {
    private final AtomicLong processedCount = new AtomicLong();
    private final AtomicLong duplicateSkippedCount = new AtomicLong();
    private final AtomicLong errorCount = new AtomicLong();

    void recordProcessed() {
        processedCount.incrementAndGet();
    }

    void recordDuplicateSkipped() {
        duplicateSkippedCount.incrementAndGet();
    }

    void recordError() {
        errorCount.incrementAndGet();
    }

    public Snapshot snapshot() {
        return new Snapshot(processedCount.get(), duplicateSkippedCount.get(), errorCount.get());
    }

    void reset() {
        processedCount.set(0);
        duplicateSkippedCount.set(0);
        errorCount.set(0);
    }

    public record Snapshot(long processedCount, long duplicateSkippedCount, long errorCount) {
    }
}

