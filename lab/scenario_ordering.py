"""Scenario 1: the refund that is processed before its payment.

Kafka promises order only inside one partition. If one customer's events can land in different
partitions, a reader can see the refund request before the payment. The cure is the message key:
the same key always goes to the same partition.

Run the same shop twice, once without a key and once keyed by customer, then read both topics back
and check every customer's events against the story order (order, payment, refund).

What "no key" means here: the producer's default behaviour for messages without a key. librdkafka
keeps sending to one partition until its current batch closes, then moves to another, so a
customer's three events usually share a partition and sometimes straddle two. How often depends on
timing (batch size, linger, machine speed), which is why the counts differ between runs and
between machines. The analysis checks the order in which ONE consumer RECEIVED the events.
"""
import json
from collections import defaultdict

from lab import config, kafka_io
from lab.events import PAYMENT_RECEIVED, REFUND_REQUESTED
from lab.shop_graph import run_shop

CUSTOMERS = 200


def produce_shop(topic: str, keyed: bool) -> tuple[int, kafka_io.DeliveryLog]:
    prod = kafka_io.producer()
    log = kafka_io.DeliveryLog()

    def sink(event: dict) -> None:
        kafka_io.send(prod, log, topic, event, key=event["customer"] if keyed else None)

    sent = run_shop(sink, CUSTOMERS, refund_every=1)
    kafka_io.flush_and_check(prod, log, sent)  # never analyse partly-written data
    return sent, log


def analyse(messages: list[dict]) -> dict:
    """Check each customer's events in the order the consumer received them."""
    last_seq: dict[str, int] = {}
    last_seq_in_partition: dict[tuple[str, int], int] = {}
    out_of_order: set[str] = set()
    out_of_order_in_one_partition: set[str] = set()
    refund_before_payment: set[str] = set()
    seen_payment: set[str] = set()
    partitions_per_customer: dict[str, set[int]] = defaultdict(set)

    for m in messages:
        e = m["event"]
        c = e["customer"]
        partitions_per_customer[c].add(m["partition"])
        if e["seq"] < last_seq_in_partition.get((c, m["partition"]), 0):
            out_of_order_in_one_partition.add(c)
        last_seq_in_partition[(c, m["partition"])] = e["seq"]
        if e["seq"] < last_seq.get(c, 0):
            out_of_order.add(c)
        last_seq[c] = max(last_seq.get(c, 0), e["seq"])
        if e["type"] == PAYMENT_RECEIVED:
            seen_payment.add(c)
        if e["type"] == REFUND_REQUESTED and c not in seen_payment:
            refund_before_payment.add(c)

    per_partition: dict[int, int] = defaultdict(int)
    for m in messages:
        per_partition[m["partition"]] += 1

    return {
        "messages_read": len(messages),
        "customers": len(last_seq),
        "customers_read_out_of_order": len(out_of_order),
        "customers_out_of_order_inside_one_partition": len(out_of_order_in_one_partition),
        "refund_seen_before_payment": len(refund_before_payment),
        "customers_spread_over_more_than_one_partition":
            sum(1 for p in partitions_per_customer.values() if len(p) > 1),
        "messages_per_partition": dict(sorted(per_partition.items())),
    }


def main() -> dict:
    results = {}
    topics = []
    try:
        for label, keyed in (("no_key", False), ("key_by_customer", True)):
            topic = kafka_io.unique_topic(f"ordering-{label.replace('_', '-')}")
            topics.append(topic)
            kafka_io.create_topic(topic)
            sent, log = produce_shop(topic, keyed)
            messages = kafka_io.read_all(topic, expect=sent)
            results[label] = {"events_sent": sent, "acknowledged": log.ok,
                              "delivery_errors": len(log.errors), **analyse(messages)}
            print(f"\n== {label}")
            print(json.dumps(results[label], indent=2))
    finally:
        kafka_io.delete_topics(*topics)
    return results


if __name__ == "__main__":
    out = main()
    # Every run is appended, because the unkeyed numbers differ from run to run.
    path = config.RESULTS_DIR / "ordering_runs.json"
    runs = json.loads(path.read_text()) if path.exists() else []
    runs.append(out)
    path.write_text(json.dumps(runs, indent=2))
