package com.smartwarehouse.consumer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.smartwarehouse.consumer.common.AppError;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
public class DlqPublisher {

    private static final Logger log = LoggerFactory.getLogger(DlqPublisher.class);

    private final KafkaTemplate<String, String> dlqKafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final String dlqTopic;

    public DlqPublisher(
            KafkaTemplate<String, String> dlqKafkaTemplate,
            @Value("${warehouse.kafka.dlq-topic:warehouse-events-dlq}") String dlqTopic) {
        this.dlqKafkaTemplate = dlqKafkaTemplate;
        this.dlqTopic = dlqTopic;
    }

    public void publish(ConsumerRecord<?, ?> record, AppError error) {
        var dlqMessage = new DlqMessage(
                record.value(),
                error.message(),
                error.code().name(),
                Instant.now().toString(),
                new DlqMessage.KafkaMetadata(record.partition(), record.offset())
        );

        try {
            String payload = objectMapper.writeValueAsString(dlqMessage);
            dlqKafkaTemplate.send(dlqTopic, payload)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish to DLQ for partition={} offset={} correlation_id={}",
                                    record.partition(), record.offset(), error.code(), ex);
                        } else {
                            log.warn("Published to DLQ partition={} offset={} error_code={} correlation_id={}",
                                    record.partition(), record.offset(), error.code(), error.message());
                        }
                    });
        } catch (Exception e) {
            log.error("Cannot serialize DLQ message for partition={} offset={}",
                    record.partition(), record.offset(), e);
        }
    }
}
