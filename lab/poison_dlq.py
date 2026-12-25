"""The same refund service, with a dead-letter topic.  Run: python -m lab.poison_dlq

A bad event is copied to the dead-letter topic, and only after Kafka has acknowledged that copy
does the bookmark move past it. Only errors in the event itself are parked: anything else (such as
a payment system that is down) still stops the service, so good events are never parked by mistake.
"""
import json
import time

from lab import kafka_io

TOPIC = "refunds-in"
DLQ = "refunds-in.dlq"
GROUP = "refund-service"


def pay(event: dict) -> None:
    amount = int(event["amount"])
    print(f"  refunded {event['order']}: {amount}")


def park(prod, msg, error: Exception) -> None:
    """Copy the original bytes to the dead-letter topic, noting why and where they came from."""
    log = kafka_io.DeliveryLog()
    prod.produce(DLQ, key=msg.key(), value=msg.value(), on_delivery=log.callback, headers={
        "error": f"{type(error).__name__}: {error}",
        "source": f"{msg.topic()}[{msg.partition()}]@{msg.offset()}",
    })
    kafka_io.flush_and_check(prod, log, 1)  # raises unless the copy was acknowledged


def main() -> None:
    c = kafka_io.consumer(GROUP)
    prod = kafka_io.producer()
    c.subscribe([TOPIC])
    wait, last = 30, time.time()  # allow time to join the group, then stop after 8 quiet seconds
    try:
        while time.time() - last < wait:
            msg = c.poll(0.5)
            if not kafka_io.check(msg):
                continue
            wait, last = 8, time.time()
            print(f"offset {msg.offset()}: {(msg.value() or b'').decode(errors='replace')}")
            try:
                pay(json.loads(msg.value()))
            except (ValueError, KeyError, TypeError) as error:  # the event itself is bad
                park(prod, msg, error)
                print(f"  parked in {DLQ}: {error}")
            c.commit(message=msg, asynchronous=False)  # after the refund, or after parking
        print("nothing left to read")
    finally:
        c.close()


if __name__ == "__main__":
    main()
