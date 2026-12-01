import base64
import json
import unittest
from unittest.mock import Mock, patch

from warehouse.consumer import Metrics, handle_record
from warehouse.wire import WireError


class ConsumerAcknowledgement(unittest.TestCase):
    def setUp(self):
        self.message = Mock()
        self.message.value.return_value = b"raw"
        self.message.key.return_value = None
        self.message.headers.return_value = []
        self.message.partition.return_value = 0
        self.message.offset.return_value = 10
        self.message.topic.return_value = "warehouse-events"
        self.codec, self.processor, self.producer, self.client = Mock(), Mock(), Mock(), Mock()
        self.codec.decode.return_value = 1, {
            "event_id": "id", "event_type": "PRODUCT_RECEIVED", "product_id": "S",
            "zone_id": "A", "quantity": 3, "timestamp": "2026-04-01T12:00:00Z",
        }
        self.processor.apply.return_value = "applied"
        self.client.commit.return_value = []
        self.metrics = Metrics()

    def handle(self):
        return handle_record(self.message, self.client, self.producer, self.codec, self.processor, self.metrics)

    def test_database_error_leaves_offset_uncommitted(self):
        self.processor.apply.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.handle()
        self.client.commit.assert_not_called()

    def test_ack_follows_successful_processing(self):
        self.processor.apply.side_effect = lambda *args: self.client.commit.assert_not_called() or "applied"
        self.handle()
        self.client.commit.assert_called_once_with(message=self.message, asynchronous=False)

    @patch("warehouse.consumer.deliver")
    def test_dlq_ack_follows_confirmed_delivery(self, deliver):
        self.codec.decode.return_value[1]["quantity"] = -5
        deliver.side_effect = lambda *args: self.client.commit.assert_not_called()
        self.handle()
        payload = json.loads(deliver.call_args.args[3])
        self.assertEqual(payload["original_event"]["quantity"], -5)
        self.assertEqual(payload["kafka_metadata"]["offset"], 10)
        self.client.commit.assert_called_once()
        self.client.reset_mock()
        deliver.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.handle()
        self.client.commit.assert_not_called()

    @patch("warehouse.consumer.deliver")
    def test_invalid_avro_and_tombstone_go_to_dlq_and_ack(self, deliver):
        self.codec.decode.side_effect = WireError("Expected a Confluent Avro frame")
        self.handle()
        payload = json.loads(deliver.call_args.args[3])
        self.assertEqual(payload["error_code"], "INVALID_AVRO")
        self.assertIsNone(payload["original_event"])
        self.assertEqual(payload["original_payload_base64"], base64.b64encode(b"raw").decode())
        self.client.commit.assert_called_once()

        self.client.reset_mock()
        deliver.reset_mock()
        self.message.value.return_value = None
        self.handle()
        tombstone_payload = json.loads(deliver.call_args.args[3])
        self.assertEqual(tombstone_payload["error_code"], "INVALID_AVRO")
        self.assertIsNone(tombstone_payload["original_payload_base64"])
        self.client.commit.assert_called_once()

    def test_unexpected_partition_fails_without_commit(self):
        self.message.partition.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "Unexpected warehouse partition"):
            self.handle()
        self.client.commit.assert_not_called()
