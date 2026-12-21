# kafka-lab

Three things that go wrong when events flow through Kafka, reproduced on a real three-broker cluster
on your own machine: out-of-order events, duplicate processing, and writes that must happen together.
A LangGraph workflow plays the shop and only produces events. There is no model and nothing is paid for.

## What you need

- Podman and Python 3.13 on Windows. The commands below are PowerShell.
- A **three-broker** cluster. Topics are created with 3 copies and `min.insync.replicas=2`, so a
  single broker fails with a replication error. `setup_cluster.ps1` starts the cluster the lab expects
  (Apache Kafka 4.4.0, brokers reachable on `localhost:29092`, `39092` and `49092`).

## Run

    .\setup_cluster.ps1
    python -m venv .venv
    .venv\Scripts\python -m pip install -r requirements.txt
    .venv\Scripts\python -m pytest -q                    # offline checks, no Kafka needed
    .venv\Scripts\python -m lab.scenario_ordering        # refund read before its payment
    .venv\Scripts\python -m lab.scenario_duplicates      # refunded twice, or never
    .venv\Scripts\python -m lab.scenario_transactions    # output and bookmark commit together

Each scenario creates its own uniquely named topics and deletes them when it finishes, also when it
fails. Results go to `results/`; the ordering scenario appends every run to `results/ordering_runs.json`.

## Files

| File | What it does |
|---|---|
| `lab/shop_graph.py` | The LangGraph shop. It emits events through a `sink` and never touches Kafka |
| `lab/events.py` | The event shape. `event_id` identifies a repeat, `seq` lets us detect reordering |
| `lab/kafka_io.py` | Topic creation, producer, consumer and a reader that returns what is in a topic |
| `lab/scenario_*.py` | The three scenarios |
| `setup_cluster.ps1` | The three-broker cluster |

## Changing the cluster address

Set `KAFKA_BOOTSTRAP`, for example `set KAFKA_BOOTSTRAP=localhost:9092`. Every entry needs its host
(`localhost:39092`, not `39092`). The client is pinned to IPv4, because Windows resolves `localhost` to
IPv6 first and the container ports answer only on IPv4.

## What the results do and do not show

- **Ordering.** "No key" means the producer's default for messages without a key: it keeps sending to
  one partition until its batch closes, then moves on. A customer's events therefore mostly share a
  partition and sometimes straddle two, so the counts depend on timing and on the machine and can be
  zero on a fast one. The analysis checks the order in which one consumer *received* the events.
  Keyed by customer, the order is guaranteed.
- **Crashes are simulated.** The service stops without committing the offset or the transaction. A real
  process kill would also leave the dead consumer in its group until the session timeout (45 s by
  default) before the restart is assigned its partitions.
- **Exactly once.** The refund "payment system" is a SQLite file, so the idempotent ledger stands in for
  an idempotency key. Kafka transactions cover writes to Kafka, not a side effect outside it.
- **One laptop.** The runs show that the behaviour exists, not how often it happens in your system.

## Licence

MIT, see [LICENSE](LICENSE).
