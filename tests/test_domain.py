import unittest

from warehouse.domain import Event, Inventory, Item, Order, StockError, plan


def event(kind, minute, version=1, **fields):
    return Event.parse({
        "event_id": f"{kind}-{minute}", "event_type": kind,
        "timestamp": f"2026-04-01T12:{minute:02d}:00Z", **fields,
    }, version)


class WarehouseRules(unittest.TestCase):
    def test_inventory_operations_and_order_reservation(self):
        state = {}
        order = None
        key = ("SKU-001", "ZONE-A")
        props = {"product_id": key[0], "zone_id": key[1]}

        def apply(change):
            nonlocal order
            result = plan(change, state, order)
            state.update(result.inventory)
            if result.order:
                order = result.order

        apply(event("PRODUCT_RECEIVED", 0, **props, quantity=100))
        apply(event("PRODUCT_RESERVED", 1, **props, quantity=30))
        apply(event("PRODUCT_MOVED", 2, **props, to_zone_id="ZONE-B", quantity=20))
        apply(event("PRODUCT_SHIPPED", 3, **props, quantity=10))
        apply(event("ORDER_CREATED", 4, order_id="O-1", items=[{**props, "quantity": 15}]))
        self.assertEqual((state[key].available, state[key].reserved), (25, 45))
        apply(event("ORDER_COMPLETED", 5, order_id="O-1"))
        self.assertEqual((state[key].available, state[key].reserved), (25, 30))
        self.assertEqual(state[("SKU-001", "ZONE-B")].available, 20)
        self.assertEqual(order.status, "COMPLETED")
        apply(event("PRODUCT_RELEASED", 6, **props, quantity=10))
        apply(event("INVENTORY_COUNTED", 7, **props, counted_quantity=0))
        self.assertEqual((state[key].available, state[key].reserved), (0, 20))

    def test_stale_move_skips_both_zones(self):
        source = ("S", "A")
        target = ("S", "B")
        newer = event("PRODUCT_RECEIVED", 5, product_id="S", zone_id="B", quantity=1)
        move = event("PRODUCT_MOVED", 2, product_id="S", zone_id="A", to_zone_id="B", quantity=1)
        result = plan(move, {source: Inventory(10), target: Inventory(1, stamp=newer.stamp)}, None)
        self.assertTrue(result.stale)
        self.assertEqual(result.inventory, {})

    def test_order_cannot_spend_another_orders_reserved_stock(self):
        props = {"product_id": "S", "zone_id": "A", "quantity": 2}
        state = {("S", "A"): Inventory(0, 5, 5)}
        with self.assertRaisesRegex(StockError, "unallocated"):
            plan(event("PRODUCT_RELEASED", 0, **props), state, None)

    def test_negative_quantity_and_duplicate_items(self):
        with self.assertRaisesRegex(StockError, "quantity"):
            event("PRODUCT_SHIPPED", 0, product_id="S", zone_id="A", quantity=-5)
        item = {"product_id": "S", "zone_id": "A", "quantity": 2}
        create = event("ORDER_CREATED", 0, order_id="O", items=[item, item])
        self.assertEqual(plan(create, {("S", "A"): Inventory(5)}, None).inventory[("S", "A")].available, 1)

    def test_equal_timestamp_is_applied_not_stale(self):
        first = event("PRODUCT_RECEIVED", 5, product_id="S", zone_id="A", quantity=10)
        second = event("PRODUCT_SHIPPED", 5, product_id="S", zone_id="A", quantity=4)
        result = plan(second, {("S", "A"): Inventory(10, stamp=first.stamp)}, None)
        self.assertFalse(result.stale)
        self.assertEqual(result.inventory[("S", "A")].available, 6)

    def test_order_edge_cases(self):
        item = {"product_id": "S", "zone_id": "A", "quantity": 1}
        for bad_items in (None, [], "not-a-list", ["not-a-dict"], [item] * 21):
            with self.subTest(bad_items=bad_items), self.assertRaises(StockError):
                event("ORDER_CREATED", 0, order_id="O", items=bad_items)

        existing = Order("CREATED", (Item("S", "A", 1),), stamp=100)
        create_after = Event.parse({
            "event_id": "dup-order", "event_type": "ORDER_CREATED",
            "timestamp": "2026-04-01T12:05:00Z", "order_id": "O", "items": [item],
        }, 1)
        with self.assertRaisesRegex(StockError, "already exists"):
            plan(create_after, {("S", "A"): Inventory(10)}, existing)

        complete = event("ORDER_COMPLETED", 5, order_id="O")
        with self.assertRaisesRegex(StockError, "CREATED"):
            plan(complete, {}, None)
        completed_order = Order("COMPLETED", (Item("S", "A", 1),), stamp=complete.stamp)
        with self.assertRaisesRegex(StockError, "CREATED"):
            plan(event("ORDER_COMPLETED", 6, order_id="O"), {("S", "A"): Inventory(10, 1, 1)}, completed_order)

        late_complete = event("ORDER_COMPLETED", 2, order_id="O")
        newer_order = Order("CREATED", (Item("S", "A", 1),), stamp=complete.stamp)
        stale = plan(late_complete, {("S", "A"): Inventory(10, 1, 1)}, newer_order)
        self.assertTrue(stale.stale)
        self.assertIsNone(stale.order)

    def test_validation_boundaries(self):
        with self.assertRaisesRegex(StockError, "differ"):
            event("PRODUCT_MOVED", 0, product_id="S", zone_id="A", to_zone_id="A", quantity=1)
        with self.assertRaisesRegex(StockError, "timezone"):
            Event.parse({
                "event_id": "no-tz", "event_type": "PRODUCT_RECEIVED",
                "timestamp": "2026-04-01T12:00:00", "product_id": "S", "zone_id": "A", "quantity": 1,
            }, 1)
        with self.assertRaisesRegex(StockError, "object"):
            Event.parse("not-a-dict", 1)

        for bad_id in ("", "   ", " SKU", "SKU ", "SKU\nFAKE", "SKU\rFAKE", "a" * 129, "я" * 65):
            with self.subTest(bad_id=bad_id), self.assertRaises(StockError):
                event("PRODUCT_RECEIVED", 0, product_id=bad_id, zone_id="A", quantity=1)

        for bad_qty in (0, -1, True, False, 2**31):
            with self.subTest(bad_qty=bad_qty), self.assertRaises(StockError):
                event("PRODUCT_RECEIVED", 0, product_id="S", zone_id="A", quantity=bad_qty)

        with self.assertRaisesRegex(StockError, "counted_quantity"):
            event("INVENTORY_COUNTED", 0, product_id="S", zone_id="A", counted_quantity=-1)

        with self.assertRaisesRegex(StockError, "supplier_id"):
            event("PRODUCT_SHIPPED", 0, version=2, product_id="S", zone_id="A", quantity=1, supplier_id="SUP-1")
        self.assertIsNone(
            event("PRODUCT_RECEIVED", 0, version=1, product_id="S", zone_id="A", quantity=1, supplier_id="SUP-1")
            .supplier_id
        )
        self.assertEqual(
            event("PRODUCT_RECEIVED", 0, version=3, product_id="S", zone_id="A", quantity=1, supplier_id="SUP-3")
            .supplier_id,
            "SUP-3",
        )

    def test_insufficient_available_stock_errors(self):
        state = {("S", "A"): Inventory(5)}
        cases = (
            event("PRODUCT_SHIPPED", 0, product_id="S", zone_id="A", quantity=6),
            event("PRODUCT_RESERVED", 0, product_id="S", zone_id="A", quantity=6),
            event("PRODUCT_MOVED", 0, product_id="S", zone_id="A", to_zone_id="B", quantity=6),
            event("ORDER_CREATED", 0, order_id="O", items=[{"product_id": "S", "zone_id": "A", "quantity": 6}]),
        )
        for change in cases:
            with self.subTest(kind=change.kind), self.assertRaisesRegex(StockError, "insufficient available"):
                plan(change, state, None)
