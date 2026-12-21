"""Scenario 2: the customer who is refunded twice (and the one who is never refunded).

Kafka only knows the offset you tell it to save. It cannot know whether the refund was paid.
So there is always a gap between "did the work" and "saved the bookmark", and a crash inside that
gap decides what happens after a restart:

  process, then commit   crash in the gap -> the event is read again   -> refunded TWICE
  commit, then process   crash in the gap -> the event is never re-read -> NEVER refunded
  process, then commit   + an idempotent refund ledger                 -> refunded exactly once

The "refund" is a row in a small SQLite ledger standing in for the payment system.
"""
import json
import os
import sqlite3
import tempfile
import time
import uuid

from lab import kafka_io
from lab.events import REFUND_REQUESTED, decode
from lab.shop_graph import run_shop

CUSTOMERS = 10
CRASH_AT_REFUND = 5  # crash while handling the 5th refund request of the first run


class SimulatedCrash(Exception):
    """Stands in for the process dying: no cleanup, no commit, nothing after this line runs."""


class Ledger:
    """Where refunds are paid. `idempotent=True` makes the ledger refuse a refund it already holds."""

    def __init__(self, path: str, idempotent: bool) -> None:
        self.db = sqlite3.connect(path)
        self.idempotent = idempotent
        constraint = "PRIMARY KEY" if idempotent else ""
        self.db.execute(f"CREATE TABLE IF NOT EXISTS refunds "
                        f"(event_id TEXT {constraint}, order_id TEXT, amount INTEGER)")
        self.db.commit()

    def pay(self, event: dict) -> None:
        verb = "INSERT OR IGNORE" if self.idempotent else "INSERT"
        self.db.execute(f"{verb} INTO refunds VALUES (?, ?, ?)",
                        (event["event_id"], event["order_id"], event["amount"]))
        self.db.commit()

    def counts(self) -> dict[str, int]:
        return dict(self.db.execute("SELECT order_id, COUNT(*) FROM refunds GROUP BY order_id"))


def service_run(topic: str, group: str, ledger: Ledger, commit_first: bool,
                crash_at: int | None) -> int:
    """One life of the refund service. Returns how many refund events it handled."""
    c = kafka_io.consumer(group)
    c.subscribe([topic])
    handled = 0
    try:
        idle_since = time.time()
        while time.time() - idle_since < 8:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            idle_since = time.time()
            event = decode(msg.value())
            if event["type"] != REFUND_REQUESTED:
                c.commit(message=msg, asynchronous=False)  # nothing to do, just move the bookmark
                continue
            handled += 1
            if commit_first:
                c.commit(message=msg, asynchronous=False)
                if crash_at == handled:
                    raise SimulatedCrash
                ledger.pay(event)
            else:
                ledger.pay(event)
                if crash_at == handled:
                    raise SimulatedCrash
                c.commit(message=msg, asynchronous=False)
    except SimulatedCrash:
        pass  # the "process" died here
    finally:
        c.close()  # with manual commits, closing does not save any offset
    return handled


def summarise(counts: dict[str, int], expected: int) -> dict:
    return {
        "refund_events_in_topic": expected,
        "orders_refunded_once": sum(1 for n in counts.values() if n == 1),
        "orders_refunded_twice": sum(1 for n in counts.values() if n > 1),
        "orders_never_refunded": expected - len(counts),
        "total_refund_rows": sum(counts.values()),
    }


def main() -> dict:
    topic = kafka_io.unique_topic("shop-events")
    kafka_io.create_topic(topic)

    prod = kafka_io.producer()
    log = kafka_io.DeliveryLog()
    run_shop(lambda e: kafka_io.send(prod, log, topic, e, key=e["customer"]),
             CUSTOMERS, refund_every=1)
    prod.flush(60)

    workdir = tempfile.mkdtemp(prefix="kafka-lab-")
    variants = [
        ("process_then_commit", dict(commit_first=False, idempotent=False)),
        ("commit_then_process", dict(commit_first=True, idempotent=False)),
        ("process_then_commit_idempotent_ledger", dict(commit_first=False, idempotent=True)),
    ]
    results = {}
    for name, opts in variants:
        group = f"refund-service-{name}-{uuid.uuid4().hex[:6]}"
        ledger = Ledger(os.path.join(workdir, f"{name}.db"), opts["idempotent"])
        first = service_run(topic, group, ledger, opts["commit_first"], CRASH_AT_REFUND)
        second = service_run(topic, group, ledger, opts["commit_first"], None)  # the restart
        results[name] = {"handled_before_crash": first, "handled_after_restart": second,
                         **summarise(ledger.counts(), CUSTOMERS)}
        print(f"\n== {name}")
        print(json.dumps(results[name], indent=2))
    kafka_io.delete_topics(topic)
    return results


if __name__ == "__main__":
    out = main()
    with open("results/duplicates.json", "w") as f:
        json.dump(out, f, indent=2)
