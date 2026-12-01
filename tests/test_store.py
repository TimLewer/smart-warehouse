import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from cassandra import ConsistencyLevel, DriverException
from cassandra.query import BatchStatement, BatchType, PreparedStatement

from warehouse.domain import Event, StockError
from warehouse.processing import Checkpoint
from warehouse.store import WarehouseStore


def parsed(kind, minute=0, version=1, **fields):
    return Event.parse({
        "event_id": f"{kind}-{minute}", "event_type": kind,
        "timestamp": f"2026-04-01T12:{minute:02d}:00Z", **fields,
    }, version)


class FakePrepared(PreparedStatement):
    def __init__(self, query):
        self.query_id = query.encode()
        self.query_string = query

    def bind(self, values):
        return SimpleNamespace(
            query_string=self.query_string, values=values,
            consistency_level=None, serial_consistency_level=None,
            keyspace=None, routing_key=None, is_idempotent=False,
            retry_policy=None, custom_payload=None,
        )


class FakeSession:
    def __init__(self, rows=None):
        self.rows = rows or {}
        self.executed = []

    def prepare(self, query):
        return FakePrepared(query)

    def execute(self, statement):
        self.executed.append(statement)
        if isinstance(statement, BatchStatement):
            return SimpleNamespace(one=lambda: None)
        query = statement.query_string
        for key, value in self.rows.items():
            if key in query:
                result = value(statement.values) if callable(value) else value
                return SimpleNamespace(one=lambda result=result: result)
        return SimpleNamespace(one=lambda: None)


class StoreBehaviour(unittest.TestCase):
    def test_zone_capacity_blocks_increase_but_allows_reduction(self):
        rows = {
            "FROM warehouse.inventory_by_product_zone": lambda key: (10, 0, 0, 0),
            "FROM warehouse.inventory_by_product": SimpleNamespace(total_available=10, total_reserved=0),
            "FROM warehouse.zones": SimpleNamespace(capacity=12, occupied_quantity=10),
        }
        store = WarehouseStore(FakeSession(rows), Mock())
        with self.assertRaisesRegex(StockError, "capacity exceeded"):
            store.build(parsed("PRODUCT_RECEIVED", 1, product_id="S", zone_id="A", quantity=5))

        overfull = {
            **rows,
            "FROM warehouse.zones": SimpleNamespace(capacity=5, occupied_quantity=10),
        }
        store = WarehouseStore(FakeSession(overfull), Mock())
        writes = store.build(parsed("PRODUCT_SHIPPED", 1, product_id="S", zone_id="A", quantity=3))
        self.assertEqual(writes["zones"], [["A", 5, 7]])
        self.assertEqual(writes["totals"], [["S", 7, 0]])

    def test_multi_item_order_aggregates_product_and_zone_deltas(self):
        stock_rows = {
            ("S1", "A"): (10, 0, 0, 0),
            ("S1", "B"): (8, 0, 0, 0),
            ("S2", "A"): (6, 0, 0, 0),
        }
        totals = {
            ("S1",): SimpleNamespace(total_available=18, total_reserved=0),
            ("S2",): SimpleNamespace(total_available=6, total_reserved=0),
        }
        zones = {
            ("A",): SimpleNamespace(capacity=100, occupied_quantity=16),
            ("B",): SimpleNamespace(capacity=100, occupied_quantity=8),
        }
        rows = {
            "FROM warehouse.inventory_by_product_zone": lambda key: stock_rows[key],
            "FROM warehouse.inventory_by_product": lambda key: totals[key],
            "FROM warehouse.zones": lambda key: zones[key],
        }
        store = WarehouseStore(FakeSession(rows), Mock())
        order_event = parsed("ORDER_CREATED", 1, order_id="O-1", items=[
            {"product_id": "S1", "zone_id": "A", "quantity": 4},
            {"product_id": "S1", "zone_id": "B", "quantity": 3},
            {"product_id": "S2", "zone_id": "A", "quantity": 2},
        ])
        writes = store.build(order_event)
        self.assertEqual(writes["status"], "applied")
        self.assertEqual(dict((p, (a, r)) for p, a, r in writes["totals"]), {"S1": (11, 7), "S2": (4, 2)})
        self.assertEqual(dict((z, (c, o)) for z, c, o in writes["zones"]), {"A": (100, 16), "B": (100, 8)})
        self.assertEqual(writes["order"][0:2], ["O-1", "CREATED"])

    def test_stale_build_and_write_batch_and_error_metric(self):
        stale_event = parsed("PRODUCT_RECEIVED", 1, product_id="S", zone_id="A", quantity=5)
        newer_event = parsed("PRODUCT_RECEIVED", 5, product_id="S", zone_id="A", quantity=5)
        rows = {"FROM warehouse.inventory_by_product_zone": (10, 0, 0, newer_event.stamp)}
        session = FakeSession(rows)
        errors = Mock()
        store = WarehouseStore(session, errors)
        writes = store.build(stale_event)
        self.assertEqual(writes["status"], "stale")
        self.assertEqual((writes["stocks"], writes["totals"], writes["zones"], writes["order"]), ([], [], [], None))

        checkpoint = Checkpoint(4, 999, json.dumps(writes))
        store.write(checkpoint)
        batch = session.executed[-1]
        self.assertIsInstance(batch, BatchStatement)
        self.assertEqual(batch.batch_type, BatchType.LOGGED)
        self.assertEqual(batch.consistency_level, ConsistencyLevel.QUORUM)
        self.assertEqual(len(batch._statements_and_parameters), 1)
        errors.assert_not_called()

        failing_session = Mock()
        failing_session.prepare.side_effect = FakePrepared
        failing_session.execute.side_effect = DriverException("boom")
        failing_store = WarehouseStore(failing_session, errors)
        with self.assertRaises(DriverException):
            failing_store.write(checkpoint)
        errors.assert_called_once()

    def test_missing_checkpoint_row_raises_clear_error(self):
        store = WarehouseStore(FakeSession(), Mock())
        with self.assertRaisesRegex(RuntimeError, "Missing stream_checkpoint"):
            store.current()
