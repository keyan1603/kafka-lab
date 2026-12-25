"""A deliberately slow consumer: half a second per order.  Run: python -m lab.lag_consumer [topic]

Stop it with Ctrl+C. It also stops by itself after 15 quiet seconds.
"""
import sys
import time

from lab import kafka_io

TOPIC = "lag-orders"
GROUP = "fulfilment"
WORK_S = 0.5  # stands in for a slow call to another system


def main() -> None:
    c = kafka_io.consumer(GROUP)
    c.subscribe([sys.argv[1] if len(sys.argv) > 1 else TOPIC])
    wait, last, handled = 90, time.time(), 0  # 90 s to get the producer started
    try:
        while time.time() - last < wait:
            msg = c.poll(0.5)
            if not kafka_io.check(msg):
                continue
            wait = 15
            time.sleep(WORK_S)
            c.commit(message=msg, asynchronous=False)
            last = time.time()
            handled += 1
            if handled % 20 == 0:
                print(f"handled {handled} (latest: partition {msg.partition()}, offset {msg.offset()})")
    except KeyboardInterrupt:
        pass
    finally:
        print(f"stopping after {handled} orders")
        c.close()


if __name__ == "__main__":
    main()
