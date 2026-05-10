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
import com.smartwarehouse.consumer.repository.OrderRepository;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Component
public class OrderCompletedHandler implements EventHandler {

    private final InventoryBatchRepository inventoryBatchRepository;
    private final OrderRepository orderRepository;
    private final CqlSession session;

    private final PreparedStatement updateByProductZone;
    private final PreparedStatement updateByProduct;
    private final PreparedStatement updateByZone;
    private final PreparedStatement updateOrderStatus;
    private final PreparedStatement insertProcessed;

    public OrderCompletedHandler(
            InventoryBatchRepository inventoryBatchRepository,
            OrderRepository orderRepository,
            CqlSession session) {
        this.inventoryBatchRepository = inventoryBatchRepository;
        this.orderRepository = orderRepository;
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
        this.updateOrderStatus = session.prepare(
                "UPDATE orders SET status=?, completed_at=? WHERE order_id=?");
        this.insertProcessed = session.prepare(
                "INSERT INTO processed_events (event_id, event_type, processed_at) VALUES (?, ?, ?)");
    }

    @Override
    public String eventType() { return "ORDER_COMPLETED"; }

    @Override
    public Result<Void> handle(WarehouseEvent event) {
        String orderId = event.getOrderId();
        List<OrderItem> items = event.getOrderItems();
        Instant ts = Instant.ofEpochMilli(event.getTimestamp());

        if (orderId == null || orderId.isBlank()) {
            return Result.err(AppError.validation("order_id is required for ORDER_COMPLETED"));
        }
        if (items == null || items.isEmpty()) {
            return Result.err(AppError.validation("order_items cannot be empty for ORDER_COMPLETED"));
        }

        BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED)
                .setConsistencyLevel(DefaultConsistencyLevel.QUORUM);

        for (OrderItem item : items) {
            String productId = item.getProductId();
            String zoneId    = item.getZoneId();
            int qty          = item.getQuantity();

            var current   = inventoryBatchRepository.findByProductAndZone(productId, zoneId);
            long available = current.map(c -> c.getAvailableQuantity()).orElse(0L);
            long reserved  = current.map(c -> c.getReservedQuantity()).orElse(0L) - qty;

            if (reserved < 0) reserved = 0;

            batch.addStatement(updateByProductZone.bind(available, reserved, ts, event.getEventId(), productId, zoneId));
            batch.addStatement(updateByProduct.bind(available, reserved, productId, zoneId));
            batch.addStatement(updateByZone.bind(available, reserved, zoneId, productId));
        }

        batch.addStatement(updateOrderStatus.bind("COMPLETED", Instant.now(), orderId));
        batch.addStatement(insertProcessed.bind(event.getEventId(), eventType(), Instant.now()));

        session.execute(batch.build());
        return Result.ok();
    }
}
