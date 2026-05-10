package com.smartwarehouse.consumer.kafka;

import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.AppError;
import com.smartwarehouse.consumer.common.Result;
import com.smartwarehouse.consumer.metrics.WarehouseMetrics;
import com.smartwarehouse.consumer.service.DlqPublisher;
import com.smartwarehouse.consumer.service.EventProcessor;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class WarehouseEventListener {

    private static final Logger log = LoggerFactory.getLogger(WarehouseEventListener.class);

    private final EventProcessor eventProcessor;
    private final DlqPublisher dlqPublisher;
    private final WarehouseMetrics metrics;

    public WarehouseEventListener(
            EventProcessor eventProcessor,
            DlqPublisher dlqPublisher,
            WarehouseMetrics metrics) {
        this.eventProcessor = eventProcessor;
        this.dlqPublisher = dlqPublisher;
        this.metrics = metrics;
    }

    @KafkaListener(
            topics = "${warehouse.kafka.topic:warehouse-events}",
            groupId = "${warehouse.kafka.consumer-group:warehouse-state-consumer}",
            containerFactory = "warehouseKafkaListenerContainerFactory"
    )
    public void onEvent(ConsumerRecord<String, WarehouseEvent> record, Acknowledgment ack) {
        WarehouseEvent event = record.value();
        String correlationId = event != null ? event.getCorrelationId() : "unknown";

        MDC.put("correlation_id", correlationId);
        Timer.Sample sample = metrics.startTimer();

        try {
            if (event == null) {
                log.error("Received null event at partition={} offset={} correlation_id={}",
                        record.partition(), record.offset(), correlationId);
                ack.acknowledge();
                return;
            }

            log.info("Processing event event_id={} event_type={} partition={} offset={} correlation_id={}",
                    event.getEventId(), event.getEventType(),
                    record.partition(), record.offset(), correlationId);

            Result<Void> result = eventProcessor.process(event);

            switch (result) {
                case Result.Ok<Void> ok -> {
                    metrics.recordProcessed(event.getEventType());
                    log.info("Event processed successfully event_id={} event_type={} correlation_id={}",
                            event.getEventId(), event.getEventType(), correlationId);
                }
                case Result.Err<Void> err when isSkippable(err.error().code()) ->
                    log.info("Event skipped event_id={} reason={} correlation_id={}",
                            event.getEventId(), err.error().message(), correlationId);
                case Result.Err<Void> err -> {
                    metrics.recordCassandraError();
                    log.warn("Event failed, routing to DLQ event_id={} error_code={} correlation_id={}",
                            event.getEventId(), err.error().code(), correlationId);
                    dlqPublisher.publish(record, err.error());
                }
            }

            ack.acknowledge();
        } catch (Exception e) {
            log.error("Unexpected error processing event partition={} offset={} correlation_id={}",
                    record.partition(), record.offset(), correlationId, e);
            dlqPublisher.publish(record, AppError.cassandra("Unexpected error: " + e.getMessage()));
            ack.acknowledge();
        } finally {
            metrics.stopTimer(sample);
            MDC.remove("correlation_id");
        }
    }

    private boolean isSkippable(AppError.ErrorCode code) {
        return code == AppError.ErrorCode.DUPLICATE_EVENT || code == AppError.ErrorCode.STALE_EVENT;
    }
}
