package com.smartwarehouse.consumer.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.data.cassandra.repository.config.EnableCassandraRepositories;

@Configuration
@EnableCassandraRepositories(basePackages = "com.smartwarehouse.consumer.repository")
public class CassandraConfig {
    // CqlSession and CassandraTemplate are auto-configured by Spring Boot
    // from spring.cassandra.* properties in application.yml
}
