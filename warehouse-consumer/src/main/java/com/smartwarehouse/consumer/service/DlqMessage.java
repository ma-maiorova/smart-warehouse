package com.smartwarehouse.consumer.service;

public record DlqMessage(
        Object originalEvent,
        String errorReason,
        String errorCode,
        String failedAt,
        KafkaMetadata kafkaMetadata
) {
    public record KafkaMetadata(int partition, long offset) {}
}
