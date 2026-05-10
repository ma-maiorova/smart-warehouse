package com.smartwarehouse.producer.api.dto;

public record EventResponse(String eventId, String correlationId, String status) {}
