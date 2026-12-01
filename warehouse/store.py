import argparse
import json
import os
import time
from dataclasses import asdict
from pathlib import Path

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import (
    EXEC_PROFILE_DEFAULT,
    Cluster,
    ExecutionProfile,
    NoHostAvailable,
)
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from warehouse.domain import Inventory, Item, Order, StockError, plan
from warehouse.processing import Checkpoint

STREAM = "warehouse-events:0"
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
QUORUM = ConsistencyLevel.QUORUM
SERIAL = ConsistencyLevel.SERIAL
DEFAULT_CAPACITY = int(os.environ.get("ZONE_CAPACITY", "1000000"))


def connect(request_timeout=5):
    hosts = os.environ.get("CASSANDRA_HOSTS", "localhost").split(",")
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="warehouse_dc"),
        consistency_level=QUORUM, retry_policy=FallthroughRetryPolicy(), request_timeout=request_timeout,
    )
    cluster = Cluster(
        hosts, execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=5,
        connect_timeout=5, max_schema_agreement_wait=20,
    )
    try:
        return cluster, cluster.connect()
    except Exception:
        cluster.shutdown()
        raise


def migrate(session):
    initial = (MIGRATIONS / "001_initial.cql").read_text().split(";")
    for query in initial[:2]:
        session.execute(query.strip())
    applied = {row.version for row in session.execute("SELECT version FROM warehouse.schema_migrations")}
    if 1 not in applied:
        for query in initial[2:]:
            if query.strip():
                session.execute(query.strip())
        session.execute("INSERT INTO warehouse.schema_migrations (version, applied_at) VALUES (1, toTimestamp(now()))")
        print("Applied migration 001_initial")
    if 2 not in applied:
        column = session.execute(
            "SELECT column_name FROM system_schema.columns WHERE keyspace_name = 'warehouse' "
            "AND table_name = 'events_by_id' AND column_name = 'supplier_id'"
        ).one()
        if not column:
            session.execute((MIGRATIONS / "002_supplier.cql").read_text().strip())
        session.execute("INSERT INTO warehouse.schema_migrations (version, applied_at) VALUES (2, toTimestamp(now()))")
        print("Applied migration 002_supplier")
    session.execute(SimpleStatement(
        "INSERT INTO warehouse.stream_checkpoint (stream, offset_id, write_stamp, pending) "
        "VALUES ('warehouse-events:0', -1, 0, '') IF NOT EXISTS", serial_consistency_level=SERIAL,
    ))


class WarehouseStore:
    def __init__(self, session, record_write_error):
        self.session = session
        self.record_write_error = record_write_error
        self.queries = {}

    def statement(self, query):
        if query not in self.queries:
            self.queries[query] = self.session.prepare(query)
        return self.queries[query]

    def row(self, query, values, consistency=QUORUM):
        statement = self.statement(query).bind(values)
        statement.consistency_level = consistency
        return self.session.execute(statement).one()

    def cas(self, query, values):
        statement = self.statement(query).bind(values)
        statement.consistency_level = QUORUM
        statement.serial_consistency_level = SERIAL
        return self.mutate(statement).one().applied

    def mutate(self, statement):
        try:
            return self.session.execute(statement)
        except (DriverException, NoHostAvailable):
            self.record_write_error()
            raise

    def current(self):
        row = self.row(
            "SELECT offset_id, write_stamp, pending FROM warehouse.stream_checkpoint WHERE stream = ?",
            (STREAM,), SERIAL,
        )
        if row is None:
            raise RuntimeError(f"Missing stream_checkpoint row for {STREAM}; run migrations first")
        return Checkpoint(row.offset_id, row.write_stamp, row.pending)

    def stage(self, previous, next_checkpoint):
        return self.cas(
            "UPDATE warehouse.stream_checkpoint SET offset_id = ?, write_stamp = ?, pending = ? "
            "WHERE stream = ? IF offset_id = ? AND pending = ''",
            (next_checkpoint.offset_id, next_checkpoint.write_stamp, next_checkpoint.pending, STREAM,
             previous.offset_id),
        )

    def finish(self, checkpoint):
        return self.cas(
            "UPDATE warehouse.stream_checkpoint SET pending = '' "
            "WHERE stream = ? IF offset_id = ? AND pending = ?",
            (STREAM, checkpoint.offset_id, checkpoint.pending),
        )

    def seen(self, event_id):
        return self.row("SELECT event_id FROM warehouse.events_by_id WHERE event_id = ?", (event_id,)) is not None

    def inventory(self, key):
        row = self.row(
            "SELECT available_quantity, reserved_quantity, order_reserved_quantity, last_event_us "
            "FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?", key,
        )
        return Inventory(*row) if row else Inventory()

    def order(self, order_id):
        row = self.row("SELECT status, items_json, last_event_us FROM warehouse.orders_by_id WHERE order_id = ?",
                       (order_id,))
        if row:
            return Order(row.status, tuple(Item(**item) for item in json.loads(row.items_json)), row.last_event_us)
        return None

    def build(self, event):
        order = self.order(event.order_id) if event.order_id else None
        old = {key: self.inventory(key) for key in event.keys(order)}
        change = plan(event, old, order)
        writes = {
            "status": "stale" if change.stale else "applied",
            "event": [event.id, event.kind, event.stamp, event.version, event.supplier_id],
            "stocks": [], "totals": [], "zones": [], "order": None,
        }
        product_delta = {}
        zone_delta = {}
        for (product, zone), stock in change.inventory.items():
            before = old[product, zone]
            available, reserved = product_delta.get(product, (0, 0))
            product_delta[product] = (available + stock.available - before.available,
                                      reserved + stock.reserved - before.reserved)
            zone_delta[zone] = zone_delta.get(zone, 0) + stock.occupied - before.occupied
            writes["stocks"].append([product, zone, stock.available, stock.reserved, stock.order_reserved, stock.stamp])
        for product, (available, reserved) in product_delta.items():
            row = self.row(
                "SELECT DISTINCT product_id, total_available, total_reserved FROM warehouse.inventory_by_product "
                "WHERE product_id = ?", (product,),
            )
            writes["totals"].append([product, (row.total_available if row else 0) + available,
                                     (row.total_reserved if row else 0) + reserved])
        for zone, delta in zone_delta.items():
            row = self.row("SELECT capacity, occupied_quantity FROM warehouse.zones WHERE zone_id = ?", (zone,))
            capacity = row.capacity if row else DEFAULT_CAPACITY
            occupied = (row.occupied_quantity if row else 0) + delta
            if delta > 0 and occupied > capacity:
                raise StockError(f"zone {zone} capacity exceeded ({occupied}/{capacity})")
            writes["zones"].append([zone, capacity, occupied])
        if change.order:
            writes["order"] = [event.order_id, change.order.status,
                               json.dumps([asdict(item) for item in change.order.items]), change.order.stamp]
        return writes

    def write(self, checkpoint):
        writes = json.loads(checkpoint.pending)
        stamp = checkpoint.write_stamp
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=QUORUM)
        for product, zone, available, reserved, order_reserved, event_stamp in writes["stocks"]:
            batch.add(self.statement(
                "INSERT INTO warehouse.inventory_by_product_zone (product_id, zone_id, available_quantity, "
                "reserved_quantity, order_reserved_quantity, last_event_us) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?"
            ), (product, zone, available, reserved, order_reserved, event_stamp, stamp))
            batch.add(self.statement(
                "INSERT INTO warehouse.inventory_by_product (product_id, zone_id, available_quantity, "
                "reserved_quantity) VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            ), (product, zone, available, reserved, stamp))
            batch.add(self.statement(
                "INSERT INTO warehouse.inventory_by_zone (zone_id, product_id, available_quantity, "
                "reserved_quantity) VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            ), (zone, product, available, reserved, stamp))
        for product, available, reserved in writes["totals"]:
            batch.add(self.statement(
                "UPDATE warehouse.inventory_by_product USING TIMESTAMP ? SET total_available = ?, "
                "total_reserved = ? WHERE product_id = ?"
            ), (stamp, available, reserved, product))
        for zone, capacity, occupied in writes["zones"]:
            batch.add(self.statement(
                "INSERT INTO warehouse.zones (zone_id, capacity, occupied_quantity) VALUES (?, ?, ?) USING TIMESTAMP ?"
            ), (zone, capacity, occupied, stamp))
        if writes["order"]:
            batch.add(self.statement(
                "INSERT INTO warehouse.orders_by_id (order_id, status, items_json, last_event_us) "
                "VALUES (?, ?, ?, ?) USING TIMESTAMP ?"
            ), (*writes["order"], stamp))
        event_id, kind, event_stamp, version, supplier = writes["event"]
        batch.add(self.statement(
            "INSERT INTO warehouse.events_by_id (event_id, event_type, event_time_us, schema_version, supplier_id, "
            "kafka_partition, kafka_offset, outcome) VALUES (?, ?, ?, ?, ?, 0, ?, ?) USING TIMESTAMP ?"
        ), (event_id, kind, event_stamp, version, supplier, checkpoint.offset_id, writes["status"], stamp))
        self.mutate(batch)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Apply Cassandra warehouse migrations")
    parser.add_argument("command", choices=["up"])
    parser.parse_args()
    for attempt in range(1, 6):
        cluster = None
        try:
            cluster, session = connect(request_timeout=20)
            migrate(session)
            break
        except (DriverException, NoHostAvailable):
            if attempt == 5:
                raise
            time.sleep(2)
        finally:
            if cluster is not None:
                cluster.shutdown()
