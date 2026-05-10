package com.smartwarehouse.consumer.repository;

import com.smartwarehouse.consumer.model.InventoryByProductZone;
import com.smartwarehouse.consumer.model.InventoryByProductZoneKey;
import org.springframework.data.cassandra.repository.CassandraRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface InventoryReadRepository
        extends CassandraRepository<InventoryByProductZone, InventoryByProductZoneKey> {}
