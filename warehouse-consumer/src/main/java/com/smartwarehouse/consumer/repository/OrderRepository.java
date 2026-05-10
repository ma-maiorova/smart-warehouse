package com.smartwarehouse.consumer.repository;

import com.smartwarehouse.consumer.model.Order;
import org.springframework.data.cassandra.repository.CassandraRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface OrderRepository extends CassandraRepository<Order, String> {}
