from dataclasses import dataclass, field
from datetime import datetime, timezone


class StockError(ValueError):
    """A permanent validation or warehouse rule violation."""


INVENTORY_EVENTS = frozenset({
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED",
})
ORDER_EVENTS = frozenset({"ORDER_CREATED", "ORDER_COMPLETED"})
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def identifier(value, name):
    if (not isinstance(value, str) or not value or value != value.strip()
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)
            or len(value.encode()) > 128):
        raise StockError(f"{name} must be a trimmed printable identifier of at most 128 UTF-8 bytes")
    return value


def quantity(value, name, minimum=1):
    if type(value) is not int or not minimum <= value <= 2**31 - 1:
        raise StockError(f"Invalid {name}: {value!r} (expected {minimum}..2147483647)")
    return value


@dataclass(frozen=True)
class Item:
    product_id: str
    zone_id: str
    quantity: int

    @property
    def key(self):
        return self.product_id, self.zone_id


@dataclass(frozen=True)
class Event:
    id: str
    kind: str
    stamp: int
    version: int
    product_id: str | None = None
    zone_id: str | None = None
    to_zone_id: str | None = None
    amount: int = 0
    order_id: str | None = None
    items: tuple[Item, ...] = ()
    supplier_id: str | None = None

    @classmethod
    def parse(cls, raw, version):
        if not isinstance(raw, dict):
            raise StockError("event must be an object")
        event_id = identifier(raw.get("event_id"), "event_id")
        kind = raw.get("event_type")
        if kind not in INVENTORY_EVENTS | ORDER_EVENTS:
            raise StockError(f"Unknown event_type: {kind!r}")
        try:
            stamp = datetime.fromisoformat(raw["timestamp"].replace("Z", "+00:00"))
            if stamp.utcoffset() is None:
                raise ValueError("timezone required")
            delta = stamp - EPOCH
            micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        except (AttributeError, KeyError, ValueError, OverflowError) as error:
            raise StockError("timestamp must be ISO 8601 with a timezone") from error
        supplier = raw.get("supplier_id") if version >= 2 else None
        if supplier is not None:
            supplier = identifier(supplier, "supplier_id")
            if kind != "PRODUCT_RECEIVED":
                raise StockError("supplier_id applies to PRODUCT_RECEIVED only")
        if kind in ORDER_EVENTS:
            order_id = identifier(raw.get("order_id"), "order_id")
            items = parse_items(raw.get("items")) if kind == "ORDER_CREATED" else ()
            return cls(event_id, kind, micros, version, order_id=order_id, items=items)
        product = identifier(raw.get("product_id"), "product_id")
        zone = identifier(raw.get("zone_id"), "zone_id")
        destination = None
        if kind == "PRODUCT_MOVED":
            destination = identifier(raw.get("to_zone_id"), "to_zone_id")
            if destination == zone:
                raise StockError("source and destination zones must differ")
        amount = (
            quantity(raw.get("counted_quantity"), "counted_quantity", 0)
            if kind == "INVENTORY_COUNTED"
            else quantity(raw.get("quantity"), "quantity")
        )
        return cls(event_id, kind, micros, version, product, zone, destination, amount,
                   supplier_id=supplier)

    def keys(self, order):
        if self.kind == "ORDER_CREATED":
            return tuple(item.key for item in self.items)
        if self.kind == "ORDER_COMPLETED":
            return tuple(item.key for item in order.items) if order else ()
        keys = ((self.product_id, self.zone_id),)
        if self.to_zone_id:
            return (*keys, (self.product_id, self.to_zone_id))
        return keys


def parse_items(items):
    if not isinstance(items, list) or not items or len(items) > 20:
        raise StockError("orders require between 1 and 20 items")
    quantities = {}
    for item in items:
        if not isinstance(item, dict):
            raise StockError("order item must be an object")
        key = (identifier(item.get("product_id"), "product_id"),
               identifier(item.get("zone_id"), "zone_id"))
        quantities[key] = quantities.get(key, 0) + quantity(item.get("quantity"), "quantity")
    return tuple(Item(*key, amount) for key, amount in sorted(quantities.items()))


@dataclass(frozen=True)
class Inventory:
    available: int = 0
    reserved: int = 0
    order_reserved: int = 0
    stamp: int = -(2**63)

    @property
    def occupied(self):
        return self.available + self.reserved


@dataclass(frozen=True)
class Order:
    status: str
    items: tuple[Item, ...]
    stamp: int


@dataclass(frozen=True)
class Change:
    inventory: dict[tuple[str, str], Inventory] = field(default_factory=dict)
    order: Order | None = None
    stale: bool = False


def update(stock, stamp, available_delta=0, reserved_delta=0, order_delta=0):
    next_stock = Inventory(stock.available + available_delta, stock.reserved + reserved_delta,
                           stock.order_reserved + order_delta, stamp)
    if next_stock.available < 0:
        raise StockError("insufficient available stock")
    if next_stock.order_reserved < 0 or next_stock.reserved < next_stock.order_reserved:
        raise StockError("insufficient unallocated reserved stock")
    return next_stock


def plan(event, inventory, order):
    stocks = {key: inventory.get(key, Inventory()) for key in event.keys(order)}
    if ((order and event.stamp < order.stamp)
            or any(event.stamp < stock.stamp for stock in stocks.values())):
        return Change(stale=True)
    if event.kind == "ORDER_CREATED":
        if order:
            raise StockError("order already exists")
        result = {item.key: update(stocks[item.key], event.stamp, -item.quantity,
                                   item.quantity, item.quantity) for item in event.items}
        return Change(result, Order("CREATED", event.items, event.stamp))
    if event.kind == "ORDER_COMPLETED":
        if not order or order.status != "CREATED":
            raise StockError("order must exist with status CREATED")
        result = {item.key: update(stocks[item.key], event.stamp, 0, -item.quantity,
                                   -item.quantity) for item in order.items}
        return Change(result, Order("COMPLETED", order.items, event.stamp))

    key = event.product_id, event.zone_id
    stock, amount = stocks[key], event.amount
    if event.kind == "PRODUCT_MOVED":
        target = event.product_id, event.to_zone_id
        return Change({key: update(stock, event.stamp, -amount),
                       target: update(stocks[target], event.stamp, amount)})
    deltas = {
        "PRODUCT_RECEIVED": (amount, 0),
        "PRODUCT_SHIPPED": (-amount, 0),
        "PRODUCT_RESERVED": (-amount, amount),
        "PRODUCT_RELEASED": (amount, -amount),
        "INVENTORY_COUNTED": (amount - stock.available, 0),
    }
    return Change({key: update(stock, event.stamp, *deltas[event.kind])})
