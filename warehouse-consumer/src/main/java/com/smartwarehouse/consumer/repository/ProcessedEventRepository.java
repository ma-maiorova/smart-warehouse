package com.smartwarehouse.consumer.repository;

import com.smartwarehouse.consumer.model.ProcessedEvent;
import org.springframework.data.cassandra.repository.CassandraRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface ProcessedEventRepository extends CassandraRepository<ProcessedEvent, String> {}
