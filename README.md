# kafka-lab

Things that go wrong when events flow through Kafka, reproduced on a real three-broker cluster on your
own machine. Part 1: out-of-order events, duplicate processing, and writes that must happen together.
Part 2: poison messages, consumer lag, hot partitions, rebalancing and brokers failing. A LangGraph
workflow plays the shop in Part 1 and only produces events. There is no model and nothing is paid for.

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

## Part 2: failures under load

These are run by hand, one window per program, so you can watch them. Unlike the Part 1 scenarios they do
not create or delete topics: create each one first with `kafka-topics.sh` (the Part 2 post on [the blog](https://karthiksolution.wordpress.com/) gives the commands).

| Failure | Run (prefix each with `.venv\Scripts\python -m`) | Topic |
|---|---|---|
| Poison message | produce three events (one with a bad amount), then `lab.poison_naive`, then `lab.poison_dlq` | `refunds-in`, `refunds-in.dlq` (1 partition) |
| Consumer lag | `lab.lag_consumer` and `lab.lag_producer` | `lag-orders` (3, then 6 partitions) |
| Hot partition | `lab.lag_consumer hot-orders` and `lab.lag_producer hot-orders --hot [--by-order]` | `hot-orders`, `hot-by-order` (6) |
| Rebalance | `lab.rebalance A --group g1 --slow [--safe]` and `lab.rebalance B --group g1 [--safe]` | `refunds-in` |
| Broker failure | `lab.broker_producer [topic] [--timeout 300]`, then `podman stop` or `kill` brokers | `fail-orders` (3, `min.insync.replicas=2`) |
| What was really stored | `lab.count_topic TOPIC --sent N` | a topic holding one run |

`lab.rebalance` keeps its small ledger in your temp folder, one file per group, so use a new group for each
fresh run. Killing two brokers makes admin commands hang until they are back.

## Files

| File | What it does |
|---|---|
| `lab/shop_graph.py` | The LangGraph shop. It emits events through a `sink` and never touches Kafka |
| `lab/events.py` | The event shape. `event_id` identifies a repeat, `seq` lets us detect reordering |
| `lab/kafka_io.py` | Topic creation, producer, consumer and a reader that returns what is in a topic |
| `lab/scenario_*.py` | The three Part 1 scenarios |
| `lab/poison_*.py`, `lag_*.py`, `rebalance.py`, `broker_producer.py`, `count_topic.py` | The Part 2 programs |
| `setup_cluster.ps1` | The three-broker cluster |

## Changing the cluster address

Set `KAFKA_BOOTSTRAP`, for example `$env:KAFKA_BOOTSTRAP = "localhost:9092"` in PowerShell. Every entry needs its host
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
