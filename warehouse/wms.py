import argparse
import json
import logging
import sys
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from warehouse.wire import BOOTSTRAP, DLQ, TOPIC, VERSIONS, Codec, Registry


def deliver(producer, topic, key, value, headers=None):
    results = []
    producer.produce(topic, key=key, value=value, headers=headers,
                     on_delivery=lambda error, message: results.append((error, message)))
    if producer.flush(16) or not results:
        raise ConnectionError(f"Delivery to {topic} was not confirmed")
    error, message = results[0]
    if error is not None:
        raise KafkaException(error)
    return message


def bootstrap():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [NewTopic(TOPIC, 1, 1), NewTopic(DLQ, 1, 1, config={"max.message.bytes": "12000000"})]
    for future in admin.create_topics(topics, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    metadata = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    if metadata.error or set(metadata.partitions) != {0}:
        raise RuntimeError(f"{TOPIC} must have exactly partition 0")
    print(json.dumps({"registered_schema_ids": Registry().register()}))


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Publish Avro warehouse events")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("bootstrap")
    send = commands.add_parser("send")
    send.add_argument("--version", type=int, choices=VERSIONS, default=1)
    source = send.add_mutually_exclusive_group(required=True)
    source.add_argument("--json")
    source.add_argument("--file", help="JSON file or - for stdin")
    args = parser.parse_args()
    if args.command == "bootstrap":
        bootstrap()
        return
    if args.file == "-":
        event = json.load(sys.stdin)
    else:
        event = json.loads(args.json if args.json is not None else Path(args.file).read_text())
    codec = Codec(Registry().ids())
    client = Producer({
        "bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "message.timeout.ms": 15000,
    })
    message = deliver(client, TOPIC, "warehouse", codec.encode(event, args.version))
    print(json.dumps({"event_id": event["event_id"], "schema_version": args.version,
                      "partition": message.partition(), "offset": message.offset()}))


if __name__ == "__main__":
    main()
