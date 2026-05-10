package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.time.Instant;

@Table("orders")
public class Order {

    @PrimaryKey("order_id")
    private String orderId;

    @Column("status")
    private String status;

    @Column("created_at")
    private Instant createdAt;

    @Column("completed_at")
    private Instant completedAt;

    public Order() {}

    public Order(String orderId, String status, Instant createdAt) {
        this.orderId = orderId;
        this.status = status;
        this.createdAt = createdAt;
    }

    public String getOrderId()       { return orderId; }
    public String getStatus()        { return status; }
    public Instant getCreatedAt()    { return createdAt; }
    public Instant getCompletedAt()  { return completedAt; }

    public void setOrderId(String orderId)         { this.orderId = orderId; }
    public void setStatus(String status)           { this.status = status; }
    public void setCreatedAt(Instant createdAt)    { this.createdAt = createdAt; }
    public void setCompletedAt(Instant completedAt){ this.completedAt = completedAt; }
}
