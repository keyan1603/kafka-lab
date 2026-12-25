"""A refund service with no plan for a bad event.  Run: python -m lab.poison_naive

It commits only after a refund succeeds, so a failure never moves the bookmark.
"""
import json
import time

from lab import kafka_io

TOPIC = "refunds-in"
GROUP = "refund-service"


def pay(event: dict) -> None:
    amount = int(event["amount"])  # raises on a value such as "forty"
    print(f"  refunded {event['order']}: {amount}")


def main() -> None:
    c = kafka_io.consumer(GROUP)
    c.subscribe([TOPIC])
    wait, last = 30, time.time()  # allow time to join the group, then stop after 8 quiet seconds
    try:
        while time.time() - last < wait:
            msg = c.poll(0.5)
            if not kafka_io.check(msg):
                continue
            wait, last = 8, time.time()
            print(f"offset {msg.offset()}: {msg.value().decode()}")
            pay(json.loads(msg.value()))
            c.commit(message=msg, asynchronous=False)  # move the bookmark only after success
        print("nothing left to read")
    finally:
        c.close()


if __name__ == "__main__":
    main()
