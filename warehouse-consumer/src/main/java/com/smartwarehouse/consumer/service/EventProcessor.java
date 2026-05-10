package com.smartwarehouse.consumer.service;

import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.AppError;
import com.smartwarehouse.consumer.common.Result;
import com.smartwarehouse.consumer.handler.EventHandler;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class EventProcessor {

    private final IdempotencyService idempotencyService;
    private final Map<String, EventHandler> handlersByType;

    public EventProcessor(IdempotencyService idempotencyService, List<EventHandler> handlers) {
        this.idempotencyService = idempotencyService;
        this.handlersByType = handlers.stream()
                .collect(Collectors.toMap(EventHandler::eventType, Function.identity()));
    }

    public Result<Void> process(WarehouseEvent event) {
        var validationResult = validate(event);
        if (validationResult.isErr()) return validationResult;

        if (idempotencyService.isAlreadyProcessed(event.getEventId())) {
            return Result.err(AppError.duplicate(event.getEventId()));
        }

        var handler = handlersByType.get(event.getEventType());
        if (handler == null) {
            return Result.err(AppError.unsupported(event.getEventType()));
        }

        return handler.handle(event);
    }

    private Result<Void> validate(WarehouseEvent event) {
        if (event.getEventId() == null || event.getEventId().isBlank()) {
            return Result.err(AppError.validation("event_id is required"));
        }
        if (event.getEventType() == null || event.getEventType().isBlank()) {
            return Result.err(AppError.validation("event_type is required"));
        }
        return Result.ok();
    }
}
