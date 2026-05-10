package com.smartwarehouse.consumer.handler;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.AppError;
import com.smartwarehouse.consumer.common.Result;
import com.smartwarehouse.consumer.repository.InventoryBatchRepository;
import com.smartwarehouse.consumer.service.OutOfOrderGuard;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class ProductMovedHandler implements EventHandler {

    private final InventoryBatchRepository inventoryBatchRepository;
    private final OutOfOrderGuard outOfOrderGuard;
    private final CqlSession session;

    private final PreparedStatement updateByProductZone;
    private final PreparedStatement updateByProduct;
    private final PreparedStatement updateByZone;
    private final PreparedStatement insertProcessed;

    public ProductMovedHandler(
            InventoryBatchRepository inventoryBatchRepository,
            OutOfOrderGuard outOfOrderGuard,
            CqlSession session) {
        this.inventoryBatchRepository = inventoryBatchRepository;
        this.outOfOrderGuard = outOfOrderGuard;
        this.session = session;

        this.updateByProductZone = session.prepare(
                "UPDATE inventory_by_product_zone " +
                "SET available_quantity=?, reserved_quantity=?, last_event_timestamp=?, last_event_id=? " +
                "WHERE product_id=? AND zone_id=?");
        this.updateByProduct = session.prepare(
                "UPDATE inventory_by_product SET available_quantity=?, reserved_quantity=? " +
                "WHERE product_id=? AND zone_id=?");
        this.updateByZone = session.prepare(
                "UPDATE inventory_by_zone SET available_quantity=?, reserved_quantity=? " +
                "WHERE zone_id=? AND product_id=?");
        this.insertProcessed = session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) VALUES (?, ?, ?)");
    }

    @Override
    public String eventType() { return "PRODUCT_MOVED"; }

    @Override
    public Result<Void> handle(WarehouseEvent event) {
        String productId  = event.getProductId();
        String fromZoneId = event.getFromZoneId();
        String toZoneId   = event.getToZoneId();
        int quantity      = event.getQuantity();
        Instant ts        = Instant.ofEpochMilli(event.getTimestamp());

        if (outOfOrderGuard.isStale(productId, fromZoneId, ts)) {
            return Result.err(AppError.stale(event.getEventId(),
                    "stale for product=" + productId + " fromZone=" + fromZoneId));
        }

        var fromCurrent = inventoryBatchRepository.findByProductAndZone(productId, fromZoneId);
        var toCurrent   = inventoryBatchRepository.findByProductAndZone(productId, toZoneId);

        long fromAvail    = fromCurrent.map(c -> c.getAvailableQuantity()).orElse(0L) - quantity;
        long fromReserved = fromCurrent.map(c -> c.getReservedQuantity()).orElse(0L);
        long toAvail      = toCurrent.map(c -> c.getAvailableQuantity()).orElse(0L) + quantity;
        long toReserved   = toCurrent.map(c -> c.getReservedQuantity()).orElse(0L);

        if (fromAvail < 0) {
            return Result.err(AppError.validation("Insufficient stock to move from zone " + fromZoneId));
        }

        Instant now = Instant.now();
        BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED)
                .setConsistencyLevel(DefaultConsistencyLevel.QUORUM);

        batch.addStatement(updateByProductZone.bind(fromAvail, fromReserved, ts, event.getEventId(), productId, fromZoneId));
        batch.addStatement(updateByProduct.bind(fromAvail, fromReserved, productId, fromZoneId));
        batch.addStatement(updateByZone.bind(fromAvail, fromReserved, fromZoneId, productId));

        batch.addStatement(updateByProductZone.bind(toAvail, toReserved, ts, event.getEventId(), productId, toZoneId));
        batch.addStatement(updateByProduct.bind(toAvail, toReserved, productId, toZoneId));
        batch.addStatement(updateByZone.bind(toAvail, toReserved, toZoneId, productId));

        batch.addStatement(insertProcessed.bind(event.getEventId(), eventType(), now));

        session.execute(batch.build());
        return Result.ok();
    }
}
