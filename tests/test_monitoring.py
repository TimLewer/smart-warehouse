import math
import unittest
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

from confluent_kafka import KafkaException
from prometheus_client import CollectorRegistry

from warehouse.monitoring import LagProbe


class LagProbeBehaviour(unittest.TestCase):
    def make_probe(self):
        registry = CollectorRegistry()
        client = Mock()
        return registry, client, LagProbe(registry, client=client)

    def test_measure_computes_lag_and_handles_uncommitted_partition(self):
        _, client, probe = self.make_probe()
        client.get_watermark_offsets.return_value = (2, 12)
        client.committed.return_value = [SimpleNamespace(offset=7, error=None)]
        self.assertEqual(probe.measure(), 5)

        client.committed.return_value = [SimpleNamespace(offset=-1001, error=None)]
        self.assertEqual(probe.measure(), 10)

        client.committed.return_value = [SimpleNamespace(offset=20, error=None)]
        self.assertEqual(probe.measure(), 0)

    def test_measure_raises_on_watermark_timeout_and_committed_error(self):
        _, client, probe = self.make_probe()
        client.get_watermark_offsets.return_value = None
        with self.assertRaises(TimeoutError):
            probe.measure()

        client.get_watermark_offsets.return_value = (0, 5)
        client.committed.return_value = [SimpleNamespace(offset=-1, error="broker down")]
        with self.assertRaises(KafkaException):
            probe.measure()

    def test_run_survives_timeout_and_kafka_error_then_recovers(self):
        registry, client, probe = self.make_probe()
        stop = Event()
        calls = 0

        def watermarks(*_, **__):
            nonlocal calls
            calls += 1
            if calls == 1:
                return None
            if calls == 2:
                raise KafkaException("temporary outage")
            return (0, 4)

        client.get_watermark_offsets.side_effect = watermarks
        client.committed.return_value = [SimpleNamespace(offset=1, error=None)]

        original_wait = stop.wait

        def step(_timeout):
            if calls == 1:
                self.assertFalse(probe.healthy)
                self.assertTrue(math.isnan(registry.get_sample_value("consumer_lag", {"partition": "0"})))
            elif calls == 2:
                self.assertFalse(probe.healthy)
            elif calls >= 3:
                stop.set()
            return original_wait(0)

        stop.wait = step
        probe.run(stop)
        self.assertTrue(probe.healthy)
        self.assertEqual(registry.get_sample_value("consumer_lag", {"partition": "0"}), 3.0)
        client.close.assert_called_once()
