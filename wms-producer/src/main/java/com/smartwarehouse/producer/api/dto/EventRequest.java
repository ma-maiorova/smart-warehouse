package com.smartwarehouse.producer.api.dto;

import jakarta.annotation.Nullable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;

import java.util.List;

public record EventRequest(
        @NotBlank String eventType,
        @Nullable String eventId,
        @Nullable String correlationId,
        @Nullable String productId,
        @Nullable String zoneId,
        @Nullable String fromZoneId,
        @Nullable String toZoneId,
        @Nullable Integer quantity,
        @Nullable String orderId,
        @Nullable @Valid List<OrderItemRequest> orderItems,
        @Nullable String supplierId,
        @Nullable Long timestampMs
) {}
