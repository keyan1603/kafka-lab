"""Sends 600 orders at about 10 a second, for one minute.

Run: python -m lab.lag_producer [topic] [--hot] [--by-order]
With --hot, one big customer places 80% of the orders.
With --by-order, the message key is the order ID instead of the customer.
"""
import argparse
import time

from lab import kafka_io
from lab.events import ORDER_PLACED, customer_id, make_event, order_id

TOPIC = "lag-orders"
TOTAL = 600
PER_SECOND = 10


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("topic", nargs="?", default=TOPIC)
    args.add_argument("--hot", action="store_true")
    args.add_argument("--by-order", action="store_true")
    a = args.parse_args()
    topic, hot = a.topic, a.hot
    key_field = "order_id" if a.by_order else "customer"
    prod = kafka_io.producer()
    log = kafka_io.DeliveryLog()
    for i in range(TOTAL):
        customer = "big-reseller" if hot and i % 5 else customer_id(i)  # 4 orders in 5
        event = make_event(ORDER_PLACED, customer, order_id(i), 20)
        kafka_io.send(prod, log, topic, event, key=event[key_field])
        if (i + 1) % 100 == 0:
            print(f"sent {i + 1}")
        time.sleep(1 / PER_SECOND)
    kafka_io.flush_and_check(prod, log, TOTAL)
    print("done")


if __name__ == "__main__":
    main()
