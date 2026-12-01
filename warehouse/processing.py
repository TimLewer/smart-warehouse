import json
import time
from dataclasses import dataclass

from warehouse.domain import StockError


@dataclass(frozen=True)
class Checkpoint:
    offset_id: int
    write_stamp: int
    pending: str


class StateProcessor:
    def __init__(self, store):
        self.store = store

    def recover(self):
        while (checkpoint := self.store.current()).pending:
            self.store.write(checkpoint)
            self.store.finish(checkpoint)
        return checkpoint

    def apply(self, offset, event):
        while True:
            previous = self.recover()
            if offset <= previous.offset_id:
                return "replay"
            if self.store.seen(event.id):
                if self.store.current() == previous:
                    return "duplicate"
                continue
            try:
                plan = self.store.build(event)
            except StockError:
                # Another owner may have changed the rows while we were reading.
                if self.store.current() != previous:
                    continue
                raise
            stamp = max(time.time_ns() // 1000, previous.write_stamp + 1)
            checkpoint = Checkpoint(offset, stamp, json.dumps(plan, separators=(",", ":")))
            if self.store.stage(previous, checkpoint):
                self.store.write(checkpoint)
                self.store.finish(checkpoint)
                return plan["status"]
