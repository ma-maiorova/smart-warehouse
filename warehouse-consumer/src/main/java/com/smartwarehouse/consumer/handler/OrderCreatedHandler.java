package com.smartwarehouse.consumer.handler;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.smartwarehouse.avro.OrderItem;
import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.AppError;
import com.smartwarehouse.consumer.common.Result;
import com.smartwarehouse.consumer.repository.InventoryBatchRepository;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Component
public class OrderCreatedHandler implements EventHandler {

    private final InventoryBatchRepository inventoryBatchRepository;
    private final CqlSession session;

    private final PreparedStatement updateByProductZone;
    private final PreparedStatement updateByProduct;
    private final PreparedStatement updateByZone;
    private final PreparedStatement insertOrder;
    private final PreparedStatement insertProcessed;

    public OrderCreatedHandler(InventoryBatchRepository inventoryBatchRepository, CqlSession session) {
        this.inventoryBatchRepository = inventoryBatchRepository;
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
        this.insertOrder = session.prepare(
                "INSERT INTO orders (order_id, status, created_at) VALUES (?, ?, ?)");
        this.insertProcessed = session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) VALUES (?, ?, ?)");
    }

    @Override
    public String eventType() { return "ORDER_CREATED"; }

    @Override
    public Result<Void> handle(WarehouseEvent event) {
        String orderId = event.getOrderId();
        List<OrderItem> items = event.getOrderItems();
        Instant ts = Instant.ofEpochMilli(event.getTimestamp());

        if (orderId == null || orderId.isBlank()) {
            return Result.err(AppError.validation("order_id is required for ORDER_CREATED"));
        }
        if (items == null || items.isEmpty()) {
            return Result.err(AppError.validation("order_items cannot be empty for ORDER_CREATED"));
        }

        BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED)
                .setConsistencyLevel(DefaultConsistencyLevel.QUORUM);

        for (OrderItem item : items) {
            String productId = item.getProductId();
            String zoneId    = item.getZoneId();
            int qty          = item.getQuantity();

            var current = inventoryBatchRepository.findByProductAndZone(productId, zoneId);
            long available = current.map(c -> c.getAvailableQuantity()).orElse(0L) - qty;
            long reserved  = current.map(c -> c.getReservedQuantity()).orElse(0L) + qty;

            if (available < 0) {
                return Result.err(AppError.validation("Insufficient stock for product " + productId +
                        " in zone " + zoneId + " to create order " + orderId));
            }

            batch.addStatement(updateByProductZone.bind(available, reserved, ts, event.getEventId(), productId, zoneId));
            batch.addStatement(updateByProduct.bind(available, reserved, productId, zoneId));
            batch.addStatement(updateByZone.bind(available, reserved, zoneId, productId));
        }

        batch.addStatement(insertOrder.bind(orderId, "CREATED", ts));
        batch.addStatement(insertProcessed.bind(event.getEventId(), eventType(), Instant.now()));

        session.execute(batch.build());
        return Result.ok();
    }
}
