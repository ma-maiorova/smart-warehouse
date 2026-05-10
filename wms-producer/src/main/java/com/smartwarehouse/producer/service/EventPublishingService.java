package com.smartwarehouse.producer.service;

import com.smartwarehouse.avro.OrderItem;
import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.producer.api.dto.EventRequest;
import com.smartwarehouse.producer.api.dto.EventResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class EventPublishingService {

    private static final Logger log = LoggerFactory.getLogger(EventPublishingService.class);

    private final KafkaTemplate<String, WarehouseEvent> kafkaTemplate;
    private final String topic;

    public EventPublishingService(
            KafkaTemplate<String, WarehouseEvent> kafkaTemplate,
            @Value("${warehouse.kafka.topic:warehouse-events}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public EventResponse publish(EventRequest request) {
        String eventId = request.eventId() != null
                ? request.eventId()
                : UUID.randomUUID().toString();
        String correlationId = request.correlationId() != null
                ? request.correlationId()
                : UUID.randomUUID().toString();

        WarehouseEvent event = buildEvent(eventId, correlationId, request);

        kafkaTemplate.send(topic, eventId, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish event event_id={} event_type={} correlation_id={}",
                                eventId, request.eventType(), correlationId, ex);
                    } else {
                        log.info("Published event event_id={} event_type={} partition={} offset={} correlation_id={}",
                                eventId, request.eventType(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                correlationId);
                    }
                });

        return new EventResponse(eventId, correlationId, "ACCEPTED");
    }

    private WarehouseEvent buildEvent(String eventId, String correlationId, EventRequest request) {
        long timestamp = request.timestampMs() != null
                ? request.timestampMs()
                : Instant.now().toEpochMilli();

        WarehouseEvent.Builder builder = WarehouseEvent.newBuilder()
                .setEventId(eventId)
                .setEventType(request.eventType())
                .setCorrelationId(correlationId)
                .setTimestamp(timestamp)
                .setProductId(request.productId())
                .setZoneId(request.zoneId())
                .setFromZoneId(request.fromZoneId())
                .setToZoneId(request.toZoneId())
                .setQuantity(request.quantity())
                .setOrderId(request.orderId())
                .setSupplierId(request.supplierId());

        if (request.orderItems() != null) {
            List<OrderItem> items = request.orderItems().stream()
                    .map(i -> OrderItem.newBuilder()
                            .setProductId(i.productId())
                            .setZoneId(i.zoneId())
                            .setQuantity(i.quantity())
                            .build())
                    .toList();
            builder.setOrderItems(items);
        }

        return builder.build();
    }
}
