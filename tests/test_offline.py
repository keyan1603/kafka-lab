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


# ---- helpers that decide whether a result can be trusted -------------------------------------

import pytest

from lab import kafka_io


class FakeError:
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code


class FakeMsg:
    def __init__(self, err=None):
        self._err = err

    def error(self):
        return self._err


def test_check_skips_nothing_and_end_of_partition_but_raises_on_real_errors():
    from confluent_kafka import KafkaError
    assert kafka_io.check(None) is False
    assert kafka_io.check(FakeMsg(FakeError(KafkaError._PARTITION_EOF))) is False
    assert kafka_io.check(FakeMsg()) is True
    with pytest.raises(RuntimeError):
        kafka_io.check(FakeMsg(FakeError(KafkaError.UNKNOWN_TOPIC_OR_PART)))


class FakeProducer:
    def __init__(self, remaining=0):
        self.remaining = remaining

    def flush(self, _timeout):
        return self.remaining


def test_flush_and_check_refuses_partial_delivery():
    log = kafka_io.DeliveryLog()
    log.callback(None, None)
    kafka_io.flush_and_check(FakeProducer(), log, expected=1)  # all acknowledged: fine
    with pytest.raises(RuntimeError):
        kafka_io.flush_and_check(FakeProducer(), log, expected=2)  # one missing
    with pytest.raises(RuntimeError):
        kafka_io.flush_and_check(FakeProducer(remaining=3), log, expected=1)
    log.callback("boom", None)
    with pytest.raises(RuntimeError):
        kafka_io.flush_and_check(FakeProducer(), log, expected=1)


def test_send_gives_up_when_the_producer_queue_never_drains():
    class Full:
        def produce(self, *a, **k):
            raise BufferError

        def poll(self, _t):
            pass

    with pytest.raises(RuntimeError):
        kafka_io.send(Full(), kafka_io.DeliveryLog(), "t", {"x": 1}, key=None, max_wait_s=0.3)


def test_delivery_log_counts_correctly_across_threads():
    import threading
    log = kafka_io.DeliveryLog()

    def work():
        for _ in range(2000):
            log.callback(None, None)

    threads = [threading.Thread(target=work) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert log.ok == 16000


def test_graph_keeps_each_customers_order_under_threaded_batching():
    import threading
    lock = threading.Lock()
    seen = {}

    def sink(event):
        with lock:
            seen.setdefault(event["customer"], []).append(event["seq"])

    run_shop(sink, customers=100, refund_every=1)
    assert all(seqs == [1, 2, 3] for seqs in seen.values())


def test_analyse_edge_cases_and_the_within_partition_guarantee():
    assert analyse([])["messages_read"] == 0
    only_order = analyse([msg(0, 0, ORDER_PLACED)])
    assert only_order["refund_seen_before_payment"] == 0
    # Same partition, correct order: nothing out of order inside that partition.
    clean = analyse([msg(2, 0, ORDER_PLACED), msg(2, 1, PAYMENT_RECEIVED), msg(2, 2, REFUND_REQUESTED)])
    assert clean["customers_out_of_order_inside_one_partition"] == 0
    # Out of order across partitions only: the within-partition count stays zero.
    crossed = analyse([msg(1, 0, REFUND_REQUESTED), msg(0, 0, PAYMENT_RECEIVED)])
    assert crossed["customers_read_out_of_order"] == 1
    assert crossed["customers_out_of_order_inside_one_partition"] == 0
