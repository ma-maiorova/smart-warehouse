package com.smartwarehouse.consumer.handler;

import com.smartwarehouse.avro.WarehouseEvent;
import com.smartwarehouse.consumer.common.Result;

public interface EventHandler {
    String eventType();
    Result<Void> handle(WarehouseEvent event);
}
