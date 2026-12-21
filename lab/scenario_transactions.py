"""Scenario 3: two writes that must happen together, or not at all.

The refund service reads `refund_requested` from one topic and writes `refund_issued` to another.
There are two things to keep in step: the output event, and the bookmark saying "I handled that one".

  plain producer        write the output, crash before saving the bookmark -> restart writes it AGAIN
  transactional         output + bookmark are one transaction; a crash aborts it, restart redoes it,
                        and a reader that only trusts committed data sees each refund once

We look at the output topic twice: with isolation read_uncommitted (sees everything ever written,
including an aborted attempt) and read_committed (sees only what was committed).
"""
import json
import time
import uuid
from collections import Counter

from confluent_kafka import TopicPartition

from lab import config, kafka_io
from lab.events import REFUND_REQUESTED, decode, encode
from lab.scenario_duplicates import (IDLE_STOP_S, JOIN_ALLOWANCE_S, SimulatedCrash)
from lab.shop_graph import run_shop

CUSTOMERS = 10
CRASH_AT_REFUND = 5


def refund_issued(event: dict) -> dict:
    return {"event_id": f"{event['order_id']}:refund_issued", "type": "refund_issued",
            "customer": event["customer"], "order_id": event["order_id"],
            "amount": event["amount"], "seq": 4}


def next_offset(msg) -> list[TopicPartition]:
    """The bookmark to save once `msg` is handled: its own partition, one past its offset."""
    return [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]


def service_run(src: str, dst: str, group: str, transactional_id: str | None,
                crash_at: int | None) -> int:
    c = kafka_io.consumer(group, **{"isolation.level": "read_committed"})
    p = None
    try:
        c.subscribe([src])
        if transactional_id:
            p = kafka_io.producer(**{"transactional.id": transactional_id})
            p.init_transactions(30)  # also aborts any transaction a crashed predecessor left open
        else:
            p = kafka_io.producer()
        handled = 0
        wait, last = JOIN_ALLOWANCE_S, time.time()
        while time.time() - last < wait:
            msg = c.poll(0.5)
            if not kafka_io.check(msg):
                continue
            wait, last = IDLE_STOP_S, time.time()
            event = decode(msg.value())
            if event["type"] != REFUND_REQUESTED:
                if transactional_id:
                    p.begin_transaction()
                    p.send_offsets_to_transaction(next_offset(msg), c.consumer_group_metadata(), 30)
                    p.commit_transaction(30)
                else:
                    c.commit(message=msg, asynchronous=False)
                continue
            handled += 1
            out = encode(refund_issued(event))
            if transactional_id:
                p.begin_transaction()
                p.produce(dst, value=out, key=event["customer"].encode())
                if crash_at == handled:
                    p.flush(30)  # the output really reached the brokers, but is not committed
                    raise SimulatedCrash
                p.send_offsets_to_transaction(next_offset(msg), c.consumer_group_metadata(), 30)
                p.commit_transaction(30)
            else:
                p.produce(dst, value=out, key=event["customer"].encode())
                p.flush(30)
                if crash_at == handled:
                    raise SimulatedCrash
                c.commit(message=msg, asynchronous=False)
        return handled
    except SimulatedCrash:
        return handled  # the "process" died here, mid-transaction if there was one
    finally:
        # Simulation note: close() leaves the group at once, so the restart is not delayed by the
        # session timeout a real kill would cause. The open transaction is deliberately NOT aborted:
        # it is the next init_transactions() with the same transactional.id that cleans it up.
        c.close()


def tally(topic: str, isolation: str) -> dict:
    msgs = kafka_io.read_all(topic, isolation=isolation)
    per_order = Counter(m["event"]["order_id"] for m in msgs)
    return {"refund_issued_events": len(msgs),
            "orders_with_exactly_one": sum(1 for n in per_order.values() if n == 1),
            "orders_with_duplicates": sum(1 for n in per_order.values() if n > 1)}


def main() -> dict:
    src = kafka_io.unique_topic("refund-requests")
    topics = [src]
    results = {}
    try:
        kafka_io.create_topic(src)
        prod = kafka_io.producer()
        log = kafka_io.DeliveryLog()
        sent = run_shop(lambda e: kafka_io.send(prod, log, src, e, key=e["customer"]),
                        CUSTOMERS, refund_every=1)
        kafka_io.flush_and_check(prod, log, sent)

        for name, transactional in (("plain_producer", False), ("transactional", True)):
            dst = kafka_io.unique_topic(f"refunds-issued-{name.replace('_', '-')}")
            topics.append(dst)
            kafka_io.create_topic(dst)
            group = f"refund-service-{name}-{uuid.uuid4().hex[:6]}"
            tid = f"refund-service-{uuid.uuid4().hex[:6]}" if transactional else None
            first = service_run(src, dst, group, tid, CRASH_AT_REFUND)
            second = service_run(src, dst, group, tid, None)  # the restart
            assert first == CRASH_AT_REFUND, f"{name}: service crashed after {first} refunds"
            assert first + second >= CUSTOMERS, f"{name}: only {first + second} refunds handled"
            results[name] = {
                "handled_before_crash": first, "handled_after_restart": second,
                "read_uncommitted": tally(dst, "read_uncommitted"),
                "read_committed": tally(dst, "read_committed"),
            }
            print(f"\n== {name}")
            print(json.dumps(results[name], indent=2))
    finally:
        kafka_io.delete_topics(*topics)
    return results


if __name__ == "__main__":
    out = main()
    (config.RESULTS_DIR / "transactions.json").write_text(json.dumps(out, indent=2))
