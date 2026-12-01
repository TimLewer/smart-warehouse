ALTER TABLE warehouse.events_by_id DROP supplier_id;
DELETE FROM warehouse.schema_migrations WHERE version = 2;
