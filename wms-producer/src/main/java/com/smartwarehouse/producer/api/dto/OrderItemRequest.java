package com.smartwarehouse.producer.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

public record OrderItemRequest(
        @NotBlank String productId,
        @NotBlank String zoneId,
        @Positive int quantity
) {}
