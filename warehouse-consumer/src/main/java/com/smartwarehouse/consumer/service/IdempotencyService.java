package com.smartwarehouse.consumer.service;

import com.smartwarehouse.consumer.repository.ProcessedEventRepository;
import org.springframework.stereotype.Service;

@Service
public class IdempotencyService {

    private final ProcessedEventRepository processedEventRepository;

    public IdempotencyService(ProcessedEventRepository processedEventRepository) {
        this.processedEventRepository = processedEventRepository;
    }

    public boolean isAlreadyProcessed(String eventId) {
        return processedEventRepository.existsById(eventId);
    }
}
