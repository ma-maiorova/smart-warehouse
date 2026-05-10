package com.smartwarehouse.consumer.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.smartwarehouse.consumer.model.InventoryByProductZone;
import com.smartwarehouse.consumer.model.InventoryByProductZoneKey;
import com.smartwarehouse.consumer.service.InventoryUpdate;
import jakarta.annotation.Nullable;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Optional;

@Repository
public class InventoryBatchRepository {

    private final CqlSession session;

    private final PreparedStatement updateByProductZone;
    private final PreparedStatement updateByProduct;
    private final PreparedStatement updateByZone;
    private final PreparedStatement insertProcessedEvent;
    private final PreparedStatement selectByProductZone;

    public InventoryBatchRepository(CqlSession session) {
        this.session = session;

        this.updateByProductZone = session.prepare(
                "UPDATE inventory_by_product_zone " +
                "SET available_quantity=?, reserved_quantity=?, last_event_timestamp=?, last_event_id=?, supplier_id=? " +
                "WHERE product_id=? AND zone_id=?");

        this.updateByProduct = session.prepare(
                "UPDATE inventory_by_product " +
                "SET available_quantity=?, reserved_quantity=? " +
                "WHERE product_id=? AND zone_id=?");

        this.updateByZone = session.prepare(
                "UPDATE inventory_by_zone " +
                "SET available_quantity=?, reserved_quantity=? " +
                "WHERE zone_id=? AND product_id=?");

        this.insertProcessedEvent = session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) VALUES (?, ?, ?)");

        this.selectByProductZone = session.prepare(
                "SELECT available_quantity, reserved_quantity, last_event_timestamp, last_event_id " +
                "FROM inventory_by_product_zone WHERE product_id=? AND zone_id=?");
    }

    public Optional<InventoryByProductZone> findByProductAndZone(String productId, String zoneId) {
        var row = session.execute(
                selectByProductZone.bind(productId, zoneId)
                        .setConsistencyLevel(DefaultConsistencyLevel.ONE)
        ).one();

        if (row == null) return Optional.empty();

        var entity = new InventoryByProductZone(productId, zoneId);
        entity.setAvailableQuantity(row.getLong("available_quantity"));
        entity.setReservedQuantity(row.getLong("reserved_quantity"));
        entity.setLastEventTimestamp(row.getInstant("last_event_timestamp"));
        entity.setLastEventId(row.getString("last_event_id"));
        return Optional.of(entity);
    }

    public void applyInventoryBatch(InventoryUpdate update, String eventId, String eventType, Instant processedAt) {
        BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED)
                .setConsistencyLevel(DefaultConsistencyLevel.QUORUM);

        batch.addStatement(updateByProductZone.bind(
                update.availableQuantity(),
                update.reservedQuantity(),
                update.lastEventTimestamp(),
                eventId,
                update.supplierId(),
                update.productId(),
                update.zoneId()));

        batch.addStatement(updateByProduct.bind(
                update.availableQuantity(),
                update.reservedQuantity(),
                update.productId(),
                update.zoneId()));

        batch.addStatement(updateByZone.bind(
                update.availableQuantity(),
                update.reservedQuantity(),
                update.zoneId(),
                update.productId()));

        batch.addStatement(insertProcessedEvent.bind(eventId, eventType, processedAt));

        session.execute(batch.build());
    }
}
