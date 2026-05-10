package com.smartwarehouse.consumer.common;

public record AppError(ErrorCode code, String message) {

    public enum ErrorCode {
        VALIDATION_ERROR,
        DUPLICATE_EVENT,
        STALE_EVENT,
        CASSANDRA_ERROR,
        KAFKA_ERROR,
        NOT_FOUND,
        UNSUPPORTED_EVENT_TYPE
    }

    public static AppError validation(String message) {
        return new AppError(ErrorCode.VALIDATION_ERROR, message);
    }

    public static AppError duplicate(String eventId) {
        return new AppError(ErrorCode.DUPLICATE_EVENT, "Event already processed: " + eventId);
    }

    public static AppError stale(String eventId, String reason) {
        return new AppError(ErrorCode.STALE_EVENT, "Stale event " + eventId + ": " + reason);
    }

    public static AppError cassandra(String message) {
        return new AppError(ErrorCode.CASSANDRA_ERROR, message);
    }

    public static AppError unsupported(String eventType) {
        return new AppError(ErrorCode.UNSUPPORTED_EVENT_TYPE, "Unknown event type: " + eventType);
    }
}
