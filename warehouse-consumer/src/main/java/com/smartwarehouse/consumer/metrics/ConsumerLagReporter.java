package com.smartwarehouse.consumer.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Component
public class ConsumerLagReporter {

    private static final Logger log = LoggerFactory.getLogger(ConsumerLagReporter.class);

    private final AdminClient adminClient;
    private final MeterRegistry meterRegistry;
    private final String topic;
    private final String consumerGroup;
    private final ConcurrentHashMap<String, Double> lagByPartition = new ConcurrentHashMap<>();

    public ConsumerLagReporter(
            AdminClient adminClient,
            MeterRegistry meterRegistry,
            @Value("${warehouse.kafka.topic:warehouse-events}") String topic,
            @Value("${warehouse.kafka.consumer-group:warehouse-state-consumer}") String consumerGroup) {
        this.adminClient = adminClient;
        this.meterRegistry = meterRegistry;
        this.topic = topic;
        this.consumerGroup = consumerGroup;
    }

    @Scheduled(fixedDelay = 10_000)
    public void updateLag() {
        try {
            var committedOffsets = adminClient
                    .listConsumerGroupOffsets(consumerGroup)
                    .partitionsToOffsetAndMetadata()
                    .get();

            Set<TopicPartition> partitions = committedOffsets.keySet().stream()
                    .filter(tp -> tp.topic().equals(topic))
                    .collect(Collectors.toSet());

            if (partitions.isEmpty()) return;

            var endOffsets = adminClient
                    .listOffsets(partitions.stream()
                            .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest())))
                    .all()
                    .get();

            for (TopicPartition tp : partitions) {
                var committed = committedOffsets.get(tp);
                var end = endOffsets.get(tp);
                if (committed == null || end == null) continue;

                double lag = Math.max(0, end.offset() - committed.offset());
                String key = tp.topic() + "-" + tp.partition();

                lagByPartition.put(key, lag);
                Gauge.builder("consumer_lag", lagByPartition, m -> m.getOrDefault(key, 0.0))
                        .tag("topic", tp.topic())
                        .tag("partition", String.valueOf(tp.partition()))
                        .description("Consumer lag per partition")
                        .register(meterRegistry);
            }
        } catch (Exception e) {
            log.warn("Failed to update consumer lag metrics correlation_id=lag-reporter: {}", e.getMessage());
        }
    }
}
