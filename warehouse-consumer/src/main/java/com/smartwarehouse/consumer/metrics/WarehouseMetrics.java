package com.smartwarehouse.consumer.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Component
public class WarehouseMetrics {

    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, Counter> processedCounters = new ConcurrentHashMap<>();
    private final Timer processingTimer;
    private final Counter cassandraWriteErrors;

    public WarehouseMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.processingTimer = Timer.builder("event_processing_duration_seconds")
                .description("Time to process a single warehouse event")
                .publishPercentileHistogram()
                .register(registry);
        this.cassandraWriteErrors = Counter.builder("cassandra_write_errors_total")
                .description("Number of errors writing to Cassandra")
                .register(registry);
    }

    public void recordProcessed(String eventType) {
        processedCounters
                .computeIfAbsent(eventType, t -> Counter.builder("events_processed_total")
                        .tag("event_type", t)
                        .description("Total events processed by type")
                        .register(registry))
                .increment();
    }

    public Timer.Sample startTimer() {
        return Timer.start(registry);
    }

    public void stopTimer(Timer.Sample sample) {
        sample.stop(processingTimer);
    }

    public void recordCassandraError() {
        cassandraWriteErrors.increment();
    }
}
