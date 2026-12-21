"""Offline checks: no Kafka needed. They pin down the parts of the lab that are plain logic."""
import os
import tempfile

from lab.events import ORDER_PLACED, PAYMENT_RECEIVED, REFUND_REQUESTED, make_event
from lab.scenario_duplicates import Ledger, summarise
from lab.scenario_ordering import analyse
from lab.shop_graph import run_shop


def test_graph_emits_each_customers_events_in_story_order():
    events = []
    count = run_shop(events.append, customers=20, refund_every=2)
    assert count == len(events)
    by_customer = {}
    for e in events:
        by_customer.setdefault(e["customer"], []).append(e["type"])
    for types in by_customer.values():
        assert types[:2] == [ORDER_PLACED, PAYMENT_RECEIVED]
        assert types in ([ORDER_PLACED, PAYMENT_RECEIVED],
                         [ORDER_PLACED, PAYMENT_RECEIVED, REFUND_REQUESTED])
    refunds = sum(1 for e in events if e["type"] == REFUND_REQUESTED)
    assert refunds == 10  # every second customer of 20


def msg(partition, offset, etype, customer="cust-001"):
    return {"partition": partition, "offset": offset,
            "event": make_event(etype, customer, "ord-001", 10)}


def test_analyse_flags_refund_read_before_payment():
    stream = [msg(0, 0, ORDER_PLACED), msg(1, 0, REFUND_REQUESTED), msg(0, 1, PAYMENT_RECEIVED)]
    result = analyse(stream)
    assert result["refund_seen_before_payment"] == 1
    assert result["customers_read_out_of_order"] == 1
    assert result["customers_spread_over_more_than_one_partition"] == 1


def test_analyse_clean_stream():
    stream = [msg(0, 0, ORDER_PLACED), msg(0, 1, PAYMENT_RECEIVED), msg(0, 2, REFUND_REQUESTED)]
    result = analyse(stream)
    assert result["refund_seen_before_payment"] == 0
    assert result["customers_read_out_of_order"] == 0


def test_idempotent_ledger_ignores_a_repeated_event_but_plain_ledger_pays_twice():
    event = make_event(REFUND_REQUESTED, "cust-001", "ord-001", 10)
    with tempfile.TemporaryDirectory() as d:
        plain = Ledger(os.path.join(d, "plain.db"), idempotent=False)
        safe = Ledger(os.path.join(d, "safe.db"), idempotent=True)
        for ledger in (plain, safe):
            ledger.pay(event)
            ledger.pay(event)
        assert plain.counts() == {"ord-001": 2}
        assert safe.counts() == {"ord-001": 1}
        plain.db.close()
        safe.db.close()


def test_summarise_counts_the_three_outcomes():
    s = summarise({"a": 1, "b": 2}, expected=3)
    assert (s["orders_refunded_once"], s["orders_refunded_twice"], s["orders_never_refunded"]) == (1, 1, 1)
