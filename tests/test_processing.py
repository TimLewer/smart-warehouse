import unittest
from unittest.mock import Mock

from warehouse.processing import Checkpoint, StateProcessor


class CassandraReplay(unittest.TestCase):
    def setUp(self):
        self.store = Mock()
        self.event = Mock(id="event")
        self.store.seen.return_value = False

    def test_interrupted_batch_is_replayed_without_replanning(self):
        pending = Checkpoint(12, 123, '{"status":"applied"}')
        self.store.current.side_effect = [pending, Checkpoint(12, 123, "")]
        self.assertEqual(StateProcessor(self.store).apply(12, self.event), "replay")
        self.store.write.assert_called_once_with(pending)
        self.store.finish.assert_called_once_with(pending)
        self.store.build.assert_not_called()

    def test_staged_batch_is_not_finished_after_an_error(self):
        self.store.current.return_value = Checkpoint(8, 123, "")
        self.store.stage.return_value = True
        self.store.build.return_value = {"status": "applied"}
        self.store.write.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            StateProcessor(self.store).apply(9, self.event)
        self.store.finish.assert_not_called()

    def test_duplicate_is_detected_before_warehouse_reads(self):
        self.store.current.return_value = Checkpoint(8, 123, "")
        self.store.seen.return_value = True
        self.assertEqual(StateProcessor(self.store).apply(9, self.event), "duplicate")
        self.store.build.assert_not_called()
        self.store.stage.assert_not_called()

    def test_marker_seen_during_a_concurrent_batch_waits_for_recovery(self):
        previous = Checkpoint(8, 123, "")
        pending = Checkpoint(9, 124, '{"status":"applied"}')
        self.store.current.side_effect = [previous, pending, pending, Checkpoint(9, 124, "")]
        self.store.seen.return_value = True
        self.assertEqual(StateProcessor(self.store).apply(9, self.event), "replay")
        self.store.write.assert_called_once_with(pending)

    def test_event_superseded_during_rebalance_uses_winning_plan(self):
        pending = Checkpoint(9, 124, '{"status":"applied"}')
        self.store.current.side_effect = [Checkpoint(8, 123, ""), pending, Checkpoint(9, 124, "")]
        self.store.stage.return_value = False
        self.store.build.return_value = {"status": "applied"}
        self.assertEqual(StateProcessor(self.store).apply(9, self.event), "replay")
        self.store.write.assert_called_once_with(pending)
