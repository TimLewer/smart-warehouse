import argparse
import base64
import json
import os
import re
import subprocess
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

COMPOSE = ["docker", "compose"]
CONSUMER = f"http://127.0.0.1:{os.getenv('WAREHOUSE_CONSUMER_PORT', '8080')}"
REGISTRY = f"http://127.0.0.1:{os.getenv('WAREHOUSE_REGISTRY_PORT', '8081')}"
PROMETHEUS = f"http://127.0.0.1:{os.getenv('WAREHOUSE_PROMETHEUS_PORT', '9090')}"
GRAFANA = f"http://127.0.0.1:{os.getenv('WAREHOUSE_GRAFANA_PORT', '3000')}"


def command(*args, check=True, data=None):
    result = subprocess.run([*COMPOSE, *args], input=data, capture_output=True, text=True, timeout=120, check=False)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(args)} exited {result.returncode}\n{result.stdout}{result.stderr}")
    return result


def response(url):
    with urlopen(url, timeout=7) as body:
        return body.read().decode()


def eventually(description, condition, timeout=90):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except (URLError, ConnectionError, TimeoutError) as error:
            last_error = error
        time.sleep(1)
    raise AssertionError(f"Timed out: {description} ({last_error or 'condition did not match'})")


def promql(expression):
    query = urlencode({"query": expression})
    result = json.loads(response(f"{PROMETHEUS}/api/v1/query?{query}"))["data"]["result"]
    return float(result[0]["value"][1]) if result else None


def cassandra_status():
    return command("exec", "-T", "cassandra-1", "nodetool", "status").stdout


class Demo:
    def __init__(self):
        self.tag = uuid.uuid4().hex[:8]
        self.a, self.b = f"A-{self.tag}", f"B-{self.tag}"

    def sku(self, number):
        return f"SKU-{number:03d}-{self.tag}"

    def event(self, kind, minute, **fields):
        return {
            "event_id": uuid.uuid4().hex, "event_type": kind,
            "timestamp": f"2026-04-01T12:{minute:02d}:00Z", **fields,
        }

    def send(self, event, version=1, outcome="applied", wait=True):
        result = command("run", "--rm", "--no-deps", "-T", "wms", "send", "--version", str(version),
                         "--file", "-", data=json.dumps(event))
        offset = json.loads(result.stdout)["offset"]
        if wait:
            def logged():
                logs = command("logs", "--tail", "300", "consumer").stdout
                entry = f"event_id={event['event_id']} event_type={event['event_type']}"
                return f"{entry} offset={offset} partition=0 outcome={outcome}" in logs

            eventually(f"{event['event_type']} at offset {offset} outcome {outcome}", logged)
        return offset

    def stock_event(self, kind, number, minute, quantity=None, zone=None, **fields):
        if quantity is not None:
            fields["quantity"] = quantity
        return self.event(kind, minute, product_id=self.sku(number), zone_id=zone or self.a, **fields)

    def query(self, cql, consistency="QUORUM", check=True):
        return command("exec", "-T", "cassandra-1", "cqlsh", "-e",
                       f"CONSISTENCY {consistency}; {cql};", check=check)

    def rows(self, selection):
        result = self.query(f"SELECT JSON {selection}")
        return [json.loads(line.strip()) for line in result.stdout.splitlines() if line.strip().startswith("{")]

    def inventory(self, number, zone=None):
        rows = self.rows(f"available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone "
                         f"WHERE product_id='{self.sku(number)}' AND zone_id='{zone or self.a}'")
        return [(row["available_quantity"], row["reserved_quantity"]) for row in rows]

    def check_stock(self, number, available, reserved=0, zone=None):
        assert self.inventory(number, zone) == [(available, reserved)], (number, available, reserved, zone)

    def basic(self):
        order = f"ORDER-{self.tag}"
        self.send(self.stock_event("PRODUCT_RECEIVED", 1, 0, 100))
        self.check_stock(1, 100)
        assert self.rows(f"total_available FROM warehouse.inventory_by_product WHERE product_id='{self.sku(1)}'") == [
            {"total_available": 100}
        ]
        self.send(self.stock_event("PRODUCT_RESERVED", 1, 1, 30))
        self.check_stock(1, 70, 30)
        self.send(self.stock_event("PRODUCT_MOVED", 1, 2, 20, to_zone_id=self.b))
        self.check_stock(1, 50, 30)
        self.check_stock(1, 20, zone=self.b)
        self.send(self.stock_event("PRODUCT_SHIPPED", 1, 3, 10))
        self.check_stock(1, 40, 30)
        item = {"product_id": self.sku(1), "zone_id": self.a, "quantity": 15}
        self.send(self.event("ORDER_CREATED", 4, order_id=order, items=[item]))
        self.check_stock(1, 25, 45)
        self.send(self.event("ORDER_COMPLETED", 5, order_id=order))
        self.check_stock(1, 25, 30)
        assert self.rows(f"status FROM warehouse.orders_by_id WHERE order_id='{order}'") == [{"status": "COMPLETED"}]
        self.send(self.stock_event("PRODUCT_RELEASED", 1, 6, 10))
        self.check_stock(1, 35, 20)
        self.send(self.stock_event("INVENTORY_COUNTED", 1, 7, counted_quantity=36))
        self.check_stock(1, 36, 20)

    def dedup(self):
        event = self.stock_event("PRODUCT_RECEIVED", 2, 0, 50)
        self.send(event)
        self.check_stock(2, 50)
        self.send(event, outcome="duplicate")
        self.check_stock(2, 50)

    def projections(self):
        self.send(self.stock_event("PRODUCT_RECEIVED", 3, 0, 100))
        self.check_stock(3, 100)
        totals = self.rows(f"zone_id, total_available, total_reserved FROM warehouse.inventory_by_product "
                           f"WHERE product_id='{self.sku(3)}'")
        assert totals == [{"zone_id": self.a, "total_available": 100, "total_reserved": 0}], totals
        by_zone = self.rows(f"product_id, available_quantity FROM warehouse.inventory_by_zone WHERE zone_id='{self.a}'")
        assert {"product_id": self.sku(3), "available_quantity": 100} in by_zone, by_zone

    def ordering(self):
        self.send(self.stock_event("PRODUCT_RECEIVED", 4, 0, 100))
        self.send(self.stock_event("PRODUCT_SHIPPED", 4, 5, 20))
        late = self.stock_event("PRODUCT_RECEIVED", 4, 2, 50)
        self.send(late, outcome="stale")
        self.check_stock(4, 80)
        assert self.rows(f"outcome FROM warehouse.events_by_id WHERE event_id='{late['event_id']}'") == [
            {"outcome": "stale"}
        ]

    def dlq(self):
        corrupt = f"not-avro-{self.tag}"
        command("exec", "-T", "kafka", "kafka-console-producer", "--bootstrap-server", "kafka:9092",
                "--topic", "warehouse-events", data=f"{corrupt}\n")
        bad = self.stock_event("PRODUCT_SHIPPED", 5, 0, -5)
        offset = self.send(bad, outcome="dlq")
        self.send(self.stock_event("PRODUCT_RECEIVED", 5, 1, 5))
        self.check_stock(5, 5)
        messages = command("exec", "-T", "kafka", "kafka-console-consumer", "--bootstrap-server", "kafka:9092",
                           "--topic", "warehouse-events-dlq", "--partition", "0", "--offset", "earliest",
                           "--timeout-ms", "3000", check=False)
        records = [json.loads(line) for line in messages.stdout.splitlines() if line.startswith("{")]
        corrupt_b64 = base64.b64encode(corrupt.encode()).decode()
        corrupt_record = next(entry for entry in records if entry["original_payload_base64"] == corrupt_b64)
        assert corrupt_record["error_code"] == "INVALID_AVRO" and corrupt_record["original_event"] is None, (
            corrupt_record
        )
        assert corrupt_record["kafka_metadata"]["partition"] == 0 and corrupt_record["failed_at"], corrupt_record
        record = next(entry for entry in records if (entry["original_event"] or {}).get("event_id") == bad["event_id"])
        assert record["error_code"] == "VALIDATION_ERROR" and "quantity" in record["error_reason"], record
        assert record["kafka_metadata"]["partition"] == 0 and record["kafka_metadata"]["offset"] == offset, record
        assert all(record["original_event"][key] == value for key, value in bad.items()), record
        assert record["original_payload_base64"] and record["failed_at"], record

    def cluster(self):
        eventually("3 Cassandra nodes UN", lambda: cassandra_status().count("\nUN ") == 3)
        self.send(self.stock_event("PRODUCT_RECEIVED", 6, 0, 200))
        self.check_stock(6, 200)
        command("stop", "cassandra-2")
        try:
            eventually("one Cassandra node DN", lambda: "\nDN " in cassandra_status())
            self.send(self.stock_event("PRODUCT_SHIPPED", 6, 1, 50))
            self.check_stock(6, 150)
            cql = f"SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='{self.sku(6)}'"
            for level in ("ONE", "QUORUM"):
                assert "150" in self.query(cql, level).stdout, level
            unavailable = self.query(cql, "ALL", check=False)
            assert "Unavailable" in unavailable.stderr + unavailable.stdout, unavailable
            print("  With cassandra-2 stopped, ONE and QUORUM succeed and ALL is unavailable.", flush=True)
        finally:
            command("start", "cassandra-2")
        eventually("3 Cassandra nodes returned to UN", lambda: cassandra_status().count("\nUN ") == 3)

    def monitoring(self):
        self.send(self.stock_event("PRODUCT_RECEIVED", 7, 0, 20))
        eventually("initial zero lag", lambda: promql('consumer_lag{partition="0"}') == 0)
        dashboard = json.loads(response(f"{GRAFANA}/api/dashboards/uid/warehouse"))["dashboard"]
        assert len(dashboard["panels"]) >= 3, dashboard
        assert json.loads(response(f"{CONSUMER}/health")) == {"kafka": True, "cassandra": True}
        order = f"MON-{self.tag}"
        item = {"product_id": self.sku(7), "zone_id": self.a, "quantity": 3}
        backlog = [
            self.stock_event("PRODUCT_RECEIVED", 7, 1, 5),
            self.stock_event("PRODUCT_RESERVED", 7, 2, 2),
            self.stock_event("PRODUCT_RELEASED", 7, 3, 1),
            self.stock_event("PRODUCT_MOVED", 7, 4, 2, to_zone_id=self.b),
            self.stock_event("PRODUCT_SHIPPED", 7, 5, 1),
            self.stock_event("INVENTORY_COUNTED", 7, 6, counted_quantity=25),
            self.event("ORDER_CREATED", 7, order_id=order, items=[item]),
            self.event("ORDER_COMPLETED", 8, order_id=order),
            self.stock_event("PRODUCT_RECEIVED", 7, 9, 1),
            self.stock_event("PRODUCT_SHIPPED", 7, 10, 1),
        ]
        command("stop", "consumer")
        try:
            for event in backlog:
                self.send(event, wait=False)
            eventually("lag increases to 10", lambda: promql('consumer_lag{partition="0"}') == 10)

            def firing():
                alerts = json.loads(response(f"{PROMETHEUS}/api/v1/alerts"))["data"]["alerts"]
                return any(alert["labels"]["alertname"] == "WarehouseConsumerLagHigh"
                           and alert["state"] == "firing" for alert in alerts)

            eventually("lag alert firing", firing)
            print("  Lag reached 10 and WarehouseConsumerLagHigh fired with consumer stopped.", flush=True)
        finally:
            command("start", "consumer")
        eventually("lag returns to zero", lambda: promql('consumer_lag{partition="0"}') == 0)
        self.check_stock(7, 22, 1)
        self.check_stock(7, 2, zone=self.b)
        def received_total(text):
            match = re.search(r'events_processed_total\{event_type="PRODUCT_RECEIVED"\} ([0-9.eE+-]+)', text)
            assert match, text
            return float(match.group(1))

        metrics = response(f"{CONSUMER}/metrics")
        processed_before_outage = received_total(metrics)
        assert processed_before_outage >= 2.0, metrics
        assert "event_processing_duration_seconds_bucket" in metrics and "cassandra_write_errors_total" in metrics
        assert "consumer_lag" in metrics

        def kafka_unavailable():
            try:
                response(f"{CONSUMER}/health")
            except HTTPError as error:
                return error.code == 503 and not json.load(error)["kafka"]
            return False

        command("stop", "kafka")
        try:
            eventually("HTTP 503 during Kafka outage", kafka_unavailable)
        finally:
            command("start", "kafka")
        eventually("health recovers after Kafka restart", lambda: json.loads(response(f"{CONSUMER}/health")) ==
                   {"kafka": True, "cassandra": True})
        metrics = response(f"{CONSUMER}/metrics")
        assert received_total(metrics) == processed_before_outage, metrics
        print("  The consumer returned HTTP 503 during Kafka downtime and recovered without restarting.", flush=True)

    def versions(self):
        old = self.stock_event("PRODUCT_RECEIVED", 8, 0, 25)
        new = self.stock_event("PRODUCT_RECEIVED", 9, 1, 30, supplier_id="SUP-001")
        for event, version, supplier in ((new, 2, "SUP-001"), (old, 1, None)):
            self.send(event, version=version)
            assert self.rows(f"supplier_id, schema_version FROM warehouse.events_by_id "
                             f"WHERE event_id='{event['event_id']}'") == [
                {"supplier_id": supplier, "schema_version": version}
            ]
        self.check_stock(8, 25)
        self.check_stock(9, 30)
        config = json.loads(response(f"{REGISTRY}/config/warehouse-events-value"))
        assert config["compatibilityLevel"] == "BACKWARD", config
        versions = json.loads(response(f"{REGISTRY}/subjects/warehouse-events-value/versions"))
        assert versions[:2] == [1, 2], versions


def main():
    demo = Demo()
    scenarios = [demo.basic, demo.dedup, demo.projections, demo.ordering, demo.dlq,
                 demo.cluster, demo.monitoring, demo.versions]
    parser = argparse.ArgumentParser(description="Run Smart Warehouse defense scenarios")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--all", action="store_true")
    selection.add_argument("--scenario", type=int, choices=range(1, len(scenarios) + 1))
    args = parser.parse_args()
    eventually("consumer ready", lambda: json.loads(response(f"{CONSUMER}/health")) ==
               {"kafka": True, "cassandra": True}, timeout=180)
    for number in range(1, len(scenarios) + 1) if args.all else (args.scenario,):
        scenario = scenarios[number - 1]
        scenario()
        print(f"PASS {number}: {scenario.__name__}", flush=True)


if __name__ == "__main__":
    main()
