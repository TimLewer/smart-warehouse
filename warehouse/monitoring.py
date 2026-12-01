import json
import logging
import signal
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Gauge,
    generate_latest,
)

from warehouse.wire import BOOTSTRAP, GROUP, TOPIC

LOG = logging.getLogger(__name__)


class LagProbe:
    def __init__(self, registry, client=None):
        # Querying offsets without subscribing keeps the probe out of the group.
        self.client = client or Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        self.lag = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"], registry=registry)
        self.partition = TopicPartition(TOPIC, 0)
        self.last_success = float("-inf")

    @property
    def healthy(self):
        return time.monotonic() - self.last_success < 10

    def measure(self):
        watermarks = self.client.get_watermark_offsets(self.partition, timeout=3)
        if watermarks is None:
            raise TimeoutError("Timed out querying Kafka watermark offsets")
        earliest, latest = watermarks
        partition, = self.client.committed([self.partition], timeout=3)
        if partition.error:
            raise KafkaException(partition.error)
        committed = partition.offset if partition.offset >= 0 else earliest
        return max(0, latest - committed)

    def run(self, stop):
        try:
            while not stop.is_set():
                try:
                    self.lag.labels(partition="0").set(self.measure())
                    self.last_success = time.monotonic()
                except (KafkaException, TimeoutError) as error:
                    LOG.warning("Lag query failed: %s", error)
                    self.last_success = float("-inf")
                    self.lag.labels(partition="0").set(float("nan"))
                stop.wait(2)
        finally:
            self.client.close()


def start_http(registry, readiness=None):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                status, content_type, body = 200, CONTENT_TYPE_LATEST, generate_latest(registry)
            elif self.path == "/health" and readiness is not None:
                checks = readiness()
                status = 200 if all(checks.values()) else 503
                content_type, body = "application/json", json.dumps(checks).encode()
            else:
                self.send_error(404)
                return
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    registry = CollectorRegistry()
    server = start_http(registry)
    try:
        LagProbe(registry).run(stop)
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
