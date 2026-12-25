"""A refund consumer that can take too long, to show what a rebalance does to work in progress.

Run: python -m lab.rebalance NAME --group GROUP [--slow] [--safe]

--slow  this consumer pays A-2, then stalls for 30 seconds before it can commit
--safe  the ledger refuses a second refund for the same order (the first consumer creates it)

The poll limit is set to 10 seconds here (the default is 5 minutes) so you do not have to wait.
"""
import argparse
import json
import sqlite3
import tempfile
import time
from pathlib import Path

from confluent_kafka import KafkaException

from lab import kafka_io

TOPIC = "refunds-in"  # A-1, A-2, A-3 from the poison message step
STALL_S = 30


def say(name: str, text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} [{name}] {text}", flush=True)


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("name")
    args.add_argument("--group", required=True)
    args.add_argument("--slow", action="store_true")
    args.add_argument("--safe", action="store_true")
    a = args.parse_args()

    db = sqlite3.connect(Path(tempfile.gettempdir()) / f"kafka-lab-{a.group}.db")
    key = "PRIMARY KEY" if a.safe else ""
    db.execute(f"CREATE TABLE IF NOT EXISTS refunds (order_id TEXT {key}, paid_by TEXT)")
    db.commit()

    c = kafka_io.consumer(a.group, **{"session.timeout.ms": 6000, "max.poll.interval.ms": 10000})
    c.subscribe(
        [TOPIC],
        on_assign=lambda _, p: say(a.name, f"given partitions {[x.partition for x in p]}"),
        on_revoke=lambda _, p: say(a.name, f"giving up partitions {[x.partition for x in p]}"),
        on_lost=lambda _, p: say(a.name, f"LOST partitions {[x.partition for x in p]}"),
    )
    last = time.time()
    try:
        while time.time() - last < 30:
            msg = c.poll(0.5)
            if msg is None:
                continue
            if msg.error():  # includes "maximum poll interval exceeded"
                say(a.name, f"Kafka says: {msg.error().str()}")
                continue
            order = json.loads(msg.value())["order"]
            cur = db.execute("INSERT OR IGNORE INTO refunds VALUES (?, ?)", (order, a.name))
            db.commit()
            verb = "PAID" if cur.rowcount else "already paid, skipped"
            say(a.name, f"offset {msg.offset()}: {verb} {order}")
            if a.slow and order == "A-2":
                say(a.name, f"stalling for {STALL_S} s before the commit ...")
                time.sleep(STALL_S)
            try:
                c.commit(message=msg, asynchronous=False)
                say(a.name, f"offset {msg.offset()}: committed")
            except KafkaException as error:
                say(a.name, f"offset {msg.offset()}: COMMIT REFUSED: {error.args[0].str()}")
            last = time.time()
    finally:
        c.close()
        rows = db.execute("SELECT order_id, paid_by FROM refunds ORDER BY order_id").fetchall()
        say(a.name, "ledger: " + ", ".join(f"{o} by {who}" for o, who in rows))
        db.close()


if __name__ == "__main__":
    main()
