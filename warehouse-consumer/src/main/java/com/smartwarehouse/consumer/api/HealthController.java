package com.smartwarehouse.consumer.api;

import com.datastax.oss.driver.api.core.CqlSession;
import org.apache.kafka.clients.admin.AdminClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.TimeUnit;

@RestController
public class HealthController {

    private static final Logger log = LoggerFactory.getLogger(HealthController.class);

    private final CqlSession cassandraSession;
    private final AdminClient kafkaAdminClient;

    public HealthController(CqlSession cassandraSession, AdminClient kafkaAdminClient) {
        this.cassandraSession = cassandraSession;
        this.kafkaAdminClient = kafkaAdminClient;
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        boolean cassandraOk = checkCassandra();
        boolean kafkaOk     = checkKafka();

        Map<String, Object> status = Map.of(
                "status",    cassandraOk && kafkaOk ? "UP" : "DOWN",
                "cassandra", cassandraOk ? "UP" : "DOWN",
                "kafka",     kafkaOk     ? "UP" : "DOWN"
        );

        if (cassandraOk && kafkaOk) {
            return ResponseEntity.ok(status);
        }
        return ResponseEntity.status(503).body(status);
    }

    private boolean checkCassandra() {
        try {
            cassandraSession.execute("SELECT now() FROM system.local");
            return true;
        } catch (Exception e) {
            log.warn("Cassandra health check failed correlation_id=health: {}", e.getMessage());
            return false;
        }
    }

    private boolean checkKafka() {
        try {
            kafkaAdminClient.listTopics().names().get(3, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            log.warn("Kafka health check failed correlation_id=health: {}", e.getMessage());
            return false;
        }
    }
}
