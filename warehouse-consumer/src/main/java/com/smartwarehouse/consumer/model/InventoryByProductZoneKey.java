package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

import java.io.Serializable;
import java.util.Objects;

@PrimaryKeyClass
public class InventoryByProductZoneKey implements Serializable {

    @PrimaryKeyColumn(name = "product_id", type = PrimaryKeyType.PARTITIONED, ordinal = 0)
    private String productId;

    @PrimaryKeyColumn(name = "zone_id", type = PrimaryKeyType.PARTITIONED, ordinal = 1)
    private String zoneId;

    public InventoryByProductZoneKey() {}

    public InventoryByProductZoneKey(String productId, String zoneId) {
        this.productId = productId;
        this.zoneId = zoneId;
    }

    public String getProductId() { return productId; }
    public String getZoneId()    { return zoneId; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof InventoryByProductZoneKey k)) return false;
        return Objects.equals(productId, k.productId) && Objects.equals(zoneId, k.zoneId);
    }

    @Override
    public int hashCode() { return Objects.hash(productId, zoneId); }
}
