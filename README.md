# kafka-lab

Three things that go wrong when events flow through Kafka, reproduced on a real three-broker cluster
on your own machine: out-of-order events, duplicate processing, and writes that must happen together.
A LangGraph workflow plays the shop and only produces events. There is no model and nothing is paid for.

## What you need

Podman with the three-broker cluster from the blog post (brokers `kafka1`, `kafka2`, `kafka3`,
reachable on `localhost:29092`, `39092` and `49092`), and Python 3.13.

## Run

    python -m venv .venv
    .venv\Scripts\python -m pip install -r requirements.txt
    .venv\Scripts\python -m pytest -q                    # offline checks, no Kafka needed
    .venv\Scripts\python -m lab.scenario_ordering        # refund read before its payment
    .venv\Scripts\python -m lab.scenario_duplicates      # refunded twice, or never
    .venv\Scripts\python -m lab.scenario_transactions    # output and bookmark commit together

Each scenario creates its own uniquely named topics and deletes them at the end. Results are also
written to `results/`.

## Files

| File | What it does |
|---|---|
| `lab/shop_graph.py` | The LangGraph shop. It emits events through a `sink` and never touches Kafka |
| `lab/events.py` | The event shape. `event_id` identifies a repeat, `seq` lets us detect reordering |
| `lab/kafka_io.py` | Topic creation, producer, consumer and a reader that returns what is in a topic |
| `lab/scenario_*.py` | The three scenarios |

## Changing the cluster address

Set `KAFKA_BOOTSTRAP`, for example `set KAFKA_BOOTSTRAP=localhost:9092`.

## Limits

The refund "payment system" is a SQLite file, so exactly-once here means exactly-once inside Kafka
plus an idempotent ledger. Kafka transactions cannot cover a side effect outside Kafka.
The ordering numbers depend on timing and differ between runs; see `results/ordering_runs.md`.

## Licence

MIT, see [LICENSE](LICENSE).
