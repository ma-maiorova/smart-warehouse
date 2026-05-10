-- Smart Warehouse Cassandra schema
-- Applied automatically by cassandra-init service at startup

CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
  'class': 'NetworkTopologyStrategy',
  'datacenter1': 3
}
AND durable_writes = true;

USE warehouse;

-- ===== Inventory tables =====

-- Table 1: Inventory by (product, zone)
-- Partition key: compound (product_id, zone_id) — direct point lookup
-- No clustering: fastest single-row access for the primary mutation path
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id           TEXT,
    zone_id              TEXT,
    available_quantity   BIGINT,
    reserved_quantity    BIGINT,
    last_event_timestamp TIMESTAMP,
    last_event_id        TEXT,
    supplier_id          TEXT,
    PRIMARY KEY ((product_id, zone_id))
);

-- Table 2: Inventory by product
-- Partition key: product_id — get all zones for a product in one query
-- Clustering key: zone_id ASC
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id         TEXT,
    zone_id            TEXT,
    available_quantity BIGINT,
    reserved_quantity  BIGINT,
    PRIMARY KEY (product_id, zone_id)
) WITH CLUSTERING ORDER BY (zone_id ASC);

-- Table 3: Inventory by zone
-- Partition key: zone_id — get all products in a zone in one query
-- Clustering key: product_id ASC
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id            TEXT,
    product_id         TEXT,
    available_quantity BIGINT,
    reserved_quantity  BIGINT,
    PRIMARY KEY (zone_id, product_id)
) WITH CLUSTERING ORDER BY (product_id ASC);

-- ===== Idempotency =====

-- Table 4: Processed events for idempotency deduplication
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT PRIMARY KEY,
    event_type   TEXT,
    processed_at TIMESTAMP
);

-- ===== Orders =====

-- Table 5: Orders
CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    status       TEXT,
    created_at   TIMESTAMP,
    completed_at TIMESTAMP
);

-- ===== Audit log =====

-- Table 6: Event log (audit trail)
-- Partition key: product_id — events per product
-- Clustering: event_timestamp DESC, event_id — newest first
CREATE TABLE IF NOT EXISTS event_log (
    product_id       TEXT,
    event_timestamp  TIMESTAMP,
    event_id         TEXT,
    event_type       TEXT,
    zone_id          TEXT,
    quantity         INT,
    correlation_id   TEXT,
    PRIMARY KEY (product_id, event_timestamp, event_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC, event_id ASC);
