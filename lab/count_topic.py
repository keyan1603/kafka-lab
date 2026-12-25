"""Counts what a broker_producer run really left in a topic.  Run: python -m lab.count_topic TOPIC --sent N

It only reads: it joins no group and saves no offsets. Use a topic that holds a single run, because
every run numbers its orders from zero.
"""
import argparse
import collections

from lab import kafka_io


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("topic")
    args.add_argument("--sent", type=int, required=True, help="the 'sent' figure the producer printed")
    a = args.parse_args()

    records = kafka_io.read_all(a.topic)
    copies = collections.Counter(r["event"]["order_id"] for r in records)
    extra = collections.Counter()
    for partition in {r["partition"] for r in records}:
        orders = [r["event"]["order_id"] for r in records if r["partition"] == partition]
        extra[partition] = len(orders) - len(set(orders))
    print(f"messages stored:        {len(records)}")
    print(f"different orders:       {len(copies)}")
    print(f"sent but never stored:  {a.sent - len(copies)}")
    print(f"extra duplicate copies: {len(records) - len(copies)}  by partition: {dict(sorted(extra.items()))}")
    print(f"most copies of one order: {max(copies.values(), default=0)}")


if __name__ == "__main__":
    main()
