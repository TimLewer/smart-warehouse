CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'warehouse_dc': 3};

CREATE TABLE IF NOT EXISTS warehouse.schema_migrations (
    version int PRIMARY KEY,
    applied_at timestamp
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    order_reserved_quantity bigint,
    last_event_us bigint,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    total_available bigint STATIC,
    total_reserved bigint STATIC,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.zones (
    zone_id text PRIMARY KEY,
    capacity bigint,
    occupied_quantity bigint
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    items_json text,
    last_event_us bigint
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_id (
    event_id text PRIMARY KEY,
    event_type text,
    event_time_us bigint,
    kafka_partition int,
    kafka_offset bigint,
    schema_version int,
    outcome text
);

CREATE TABLE IF NOT EXISTS warehouse.stream_checkpoint (
    stream text PRIMARY KEY,
    offset_id bigint,
    write_stamp bigint,
    pending text
);
