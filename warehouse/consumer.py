import base64
import json
import logging
import signal
from datetime import datetime, timezone
from threading import Event as StopEvent
from threading import Thread

from cassandra import DriverException
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaException, Producer
from prometheus_client import CollectorRegistry, Counter, Histogram

from warehouse.domain import INVENTORY_EVENTS, ORDER_EVENTS, Event, StockError
from warehouse.monitoring import LagProbe, start_http
from warehouse.processing import StateProcessor
from warehouse.store import STREAM, WarehouseStore, connect
from warehouse.wire import (
    BOOTSTRAP,
    DLQ,
    GROUP,
    TOPIC,
    Codec,
    Registry,
    RegistryError,
    WireError,
)
from warehouse.wms import deliver

LOG = logging.getLogger(__name__)


class Metrics:
    def __init__(self):
        self.registry = CollectorRegistry()
        self.processed = Counter("events_processed_total", "Events applied to warehouse state",
                                 ["event_type"], registry=self.registry)
        for kind in sorted(INVENTORY_EVENTS | ORDER_EVENTS):
            self.processed.labels(event_type=kind)
        self.duration = Histogram("event_processing_duration_seconds", "Record handling time, including ack",
                                  registry=self.registry)
        self.write_errors = Counter("cassandra_write_errors_total", "Failed Cassandra write attempts",
                                    registry=self.registry)


def encoded(value):
    return base64.b64encode(value).decode() if value is not None else None


def dead_letter(message, original, error):
    return {
        "original_event": original,
        "original_payload_base64": encoded(message.value()),
        "error_reason": str(error),
        "error_code": "INVALID_AVRO" if isinstance(error, WireError) else "VALIDATION_ERROR",
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {
            "topic": message.topic(), "partition": message.partition(), "offset": message.offset(),
            "key_base64": encoded(message.key()),
            "headers_base64": [[key, encoded(value)] for key, value in (message.headers() or [])],
        },
    }


def handle_record(message, consumer, producer, codec, processor, metrics):
    if message.partition() != 0:
        raise RuntimeError(f"Unexpected warehouse partition: {message.partition()}")
    original = None
    offset = message.offset()
    with metrics.duration.time():
        try:
            version, original = codec.decode(message.value())
            event = Event.parse(original, version)
            outcome = processor.apply(offset, event)
            if outcome == "applied":
                metrics.processed.labels(event_type=event.kind).inc()
        except (WireError, StockError) as error:
            outcome = "dlq"
            payload = dead_letter(message, original, error)
            key = f"{message.topic()}:{message.partition()}:{offset}"
            deliver(producer, DLQ, key, json.dumps(payload, ensure_ascii=False).encode())
            LOG.warning("DLQ source=%s error=%s", key, error)
        for result in consumer.commit(message=message, asynchronous=False):
            if result.error:
                raise KafkaException(result.error)
    LOG.info("event_id=%s event_type=%s offset=%s partition=%s outcome=%s",
             (original or {}).get("event_id"), (original or {}).get("event_type"),
             offset, message.partition(), outcome)


def consume(stop, assigned, processor, codec, metrics):
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": GROUP, "auto.offset.reset": "earliest",
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "socket.timeout.ms": 10000,
    })
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "message.timeout.ms": 15000,
        "message.max.bytes": 12000000,
    })
    try:
        processor.recover()
        metadata = client.list_topics(TOPIC, timeout=5).topics.get(TOPIC)
        if not metadata or metadata.error:
            raise ConnectionError(f"Kafka topic {TOPIC} is unavailable")
        if set(metadata.partitions) != {0}:
            raise RuntimeError(f"{TOPIC} must have exactly partition 0")
        def on_assign(_, partitions):
            if partitions:
                assigned.set()

        def on_partition_loss(*_):
            assigned.clear()

        client.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_partition_loss, on_lost=on_partition_loss)
        LOG.info("Subscribed to topic=%s group=%s", TOPIC, GROUP)
        while not stop.is_set():
            message = client.poll(0.5)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            handle_record(message, client, producer, codec, processor, metrics)
    finally:
        assigned.clear()
        client.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = StopEvent()
    assigned = StopEvent()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    metrics = Metrics()
    lag = LagProbe(metrics.registry)
    store = None
    cluster = None
    codec = None

    def readiness():
        available = False
        if store is not None:
            try:
                available = store.row("SELECT offset_id FROM warehouse.stream_checkpoint WHERE stream = ?",
                                      (STREAM,)) is not None
            except (DriverException, NoHostAvailable):
                pass
        return {"kafka": assigned.is_set() and lag.healthy, "cassandra": available}

    server = start_http(metrics.registry, readiness)
    Thread(target=lag.run, args=(stop,), daemon=True).start()
    try:
        while not stop.is_set():
            try:
                if store is None:
                    cluster, session = connect()
                    store = WarehouseStore(session, metrics.write_errors.inc)
                if codec is None:
                    codec = Codec(Registry().ids())
                consume(stop, assigned, StateProcessor(store), codec, metrics)
            except (DriverException, NoHostAvailable, KafkaException, RegistryError, ConnectionError) as error:
                LOG.warning("Pipeline unavailable, will resume from committed offset: %s", error)
                stop.wait(2)
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        if cluster is not None:
            cluster.shutdown()


if __name__ == "__main__":
    main()
