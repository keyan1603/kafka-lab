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
import shutil
import sqlite3
import tempfile
import time
import uuid

from lab import config, kafka_io
from lab.events import REFUND_REQUESTED, decode
from lab.shop_graph import run_shop

CUSTOMERS = 10
CRASH_AT_REFUND = 5  # crash while handling the 5th refund request of the first run
JOIN_ALLOWANCE_S = 30  # how long a service may take to get its first message
IDLE_STOP_S = 8        # after that, how long the topic must stay quiet before the service stops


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
        # A new group needs time to join and be assigned partitions, so the clock only starts
        # counting idle time after the first message (or after a generous join allowance).
        wait, last = JOIN_ALLOWANCE_S, time.time()
        while time.time() - last < wait:
            msg = c.poll(0.5)
            if not kafka_io.check(msg):
                continue
            wait, last = IDLE_STOP_S, time.time()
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
        pass  # the "process" died here: the commit below this line never happens
    finally:
        # Simulation note: close() tells the group we are leaving, so the restart gets its
        # partitions at once. A real kill would leave the dead member in the group until its
        # session timeout (45 s by default). With manual commits, close() saves no offset.
        c.close()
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
    workdir = tempfile.mkdtemp(prefix="kafka-lab-")
    ledgers: list[Ledger] = []
    results = {}
    try:
        kafka_io.create_topic(topic)
        prod = kafka_io.producer()
        log = kafka_io.DeliveryLog()
        sent = run_shop(lambda e: kafka_io.send(prod, log, topic, e, key=e["customer"]),
                        CUSTOMERS, refund_every=1)
        kafka_io.flush_and_check(prod, log, sent)

        variants = [
            ("process_then_commit", dict(commit_first=False, idempotent=False)),
            ("commit_then_process", dict(commit_first=True, idempotent=False)),
            ("process_then_commit_idempotent_ledger", dict(commit_first=False, idempotent=True)),
        ]
        for name, opts in variants:
            group = f"refund-service-{name}-{uuid.uuid4().hex[:6]}"
            ledger = Ledger(os.path.join(workdir, f"{name}.db"), opts["idempotent"])
            ledgers.append(ledger)
            first = service_run(topic, group, ledger, opts["commit_first"], CRASH_AT_REFUND)
            second = service_run(topic, group, ledger, opts["commit_first"], None)  # the restart
            # The first life must really have reached the crash point, and the two lives together
            # must have seen every refund request; otherwise the counts below would mean nothing.
            assert first == CRASH_AT_REFUND, f"{name}: service crashed after {first} refunds"
            assert first + second >= CUSTOMERS, f"{name}: only {first + second} refunds handled"
            results[name] = {"handled_before_crash": first, "handled_after_restart": second,
                             **summarise(ledger.counts(), CUSTOMERS)}
            print(f"\n== {name}")
            print(json.dumps(results[name], indent=2))
    finally:
        for ledger in ledgers:
            ledger.db.close()
        shutil.rmtree(workdir, ignore_errors=True)
        kafka_io.delete_topics(topic)
    return results


if __name__ == "__main__":
    out = main()
    (config.RESULTS_DIR / "duplicates.json").write_text(json.dumps(out, indent=2))
