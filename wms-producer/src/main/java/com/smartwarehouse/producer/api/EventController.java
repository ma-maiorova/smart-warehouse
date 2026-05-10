package com.smartwarehouse.producer.api;

import com.smartwarehouse.producer.api.dto.EventRequest;
import com.smartwarehouse.producer.api.dto.EventResponse;
import com.smartwarehouse.producer.service.EventPublishingService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/events")
public class EventController {

    private final EventPublishingService publishingService;

    public EventController(EventPublishingService publishingService) {
        this.publishingService = publishingService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public EventResponse publish(@Valid @RequestBody EventRequest request) {
        return publishingService.publish(request);
    }
}
