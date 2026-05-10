package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.cql.Ordering;
import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

import java.io.Serializable;
import java.util.Objects;

@PrimaryKeyClass
public class InventoryByZoneKey implements Serializable {

    @PrimaryKeyColumn(name = "zone_id", type = PrimaryKeyType.PARTITIONED)
    private String zoneId;

    @PrimaryKeyColumn(name = "product_id", type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING)
    private String productId;

    public InventoryByZoneKey() {}

    public InventoryByZoneKey(String zoneId, String productId) {
        this.zoneId = zoneId;
        this.productId = productId;
    }

    public String getZoneId()    { return zoneId; }
    public String getProductId() { return productId; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof InventoryByZoneKey k)) return false;
        return Objects.equals(zoneId, k.zoneId) && Objects.equals(productId, k.productId);
    }

    @Override
    public int hashCode() { return Objects.hash(zoneId, productId); }
}
