"""Sends 5 orders a second and reports once a second, so you can stop brokers while it runs.

Run: python -m lab.broker_producer [topic] [--seconds N] [--timeout S]     (stop early with Ctrl+C)

A message that is not acknowledged within --timeout seconds counts as failed. It is 15 here so that
failures show up quickly; the client's own default is 300 (5 minutes).
"""
import argparse
import time

from lab import kafka_io
from lab.events import ORDER_PLACED, customer_id, make_event, order_id


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("topic", nargs="?", default="fail-orders")
    args.add_argument("--seconds", type=int, default=150)
    args.add_argument("--timeout", type=int, default=15)
    a = args.parse_args()

    prod = kafka_io.producer(**{"delivery.timeout.ms": a.timeout * 1000})
    log = kafka_io.DeliveryLog()
    sent, shown_errors = 0, 0
    start = next_report = time.time()
    try:
        while time.time() - start < a.seconds:
            event = make_event(ORDER_PLACED, customer_id(sent), order_id(sent), 20)
            kafka_io.send(prod, log, a.topic, event, key=event["order_id"])
            sent += 1
            time.sleep(0.2)
            prod.poll(0)  # collect delivery results
            if time.time() >= next_report:
                next_report = time.time() + 1
                waiting = sent - log.ok - len(log.errors)
                print(f"{time.strftime('%H:%M:%S')}  sent {sent:4}  acked {log.ok:4}  "
                      f"waiting {waiting:3}  failed {len(log.errors):3}", flush=True)
                for error in log.errors[shown_errors:shown_errors + 1]:
                    print(f"          first new error: {error}")
                shown_errors = len(log.errors)
    except KeyboardInterrupt:
        pass
    finally:
        left = prod.flush(a.timeout + 5)  # long enough for every message to be acked or to fail
        print(f"finished: sent {sent}, acked {log.ok}, failed {len(log.errors)}, still unacknowledged {left}")


if __name__ == "__main__":
    main()
