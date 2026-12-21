"""Small helpers around confluent-kafka so each scenario reads like the story it tells."""
import threading
import time
import uuid

from confluent_kafka import (OFFSET_BEGINNING, Consumer, KafkaError, Producer,
                             TopicPartition)
from confluent_kafka.admin import AdminClient, NewTopic

from lab import config
from lab.events import decode, encode


def admin() -> AdminClient:
    return AdminClient(dict(config.COMMON))


def unique_topic(prefix: str) -> str:
    """A fresh topic name per run, so an earlier run can never leak into this one."""
    return f"{prefix}-{uuid.uuid4().hex[:6]}"


def create_topic(name: str) -> None:
    topic = NewTopic(name, num_partitions=config.PARTITIONS,
                     replication_factor=config.REPLICATION_FACTOR,
                     config={"min.insync.replicas": str(config.MIN_INSYNC_REPLICAS)})
    client = admin()  # keep a reference: the client must outlive its futures
    for future in client.create_topics([topic]).values():
        future.result(30)
    # Wait until the metadata shows every partition has a leader before anyone writes.
    deadline = time.time() + 30
    while time.time() < deadline:
        md = client.list_topics(name, timeout=10).topics.get(name)
        if md and len(md.partitions) == config.PARTITIONS and all(
                p.leader >= 0 for p in md.partitions.values()):
            return
        time.sleep(0.3)
    raise RuntimeError(f"topic {name} did not become ready")


def delete_topics(*names: str) -> None:
    """Best-effort cleanup that says out loud when it could not clean up."""
    client = admin()
    for name, future in client.delete_topics(list(names)).items():
        try:
            future.result(30)
        except Exception as exc:
            print(f"warning: could not delete topic {name}: {exc}")


def producer(**overrides) -> Producer:
    """acks=all plus idempotence: the settings we trust for a durable write (see Part 1)."""
    settings = {
        **config.COMMON,
        "acks": "all",
        "enable.idempotence": True,
    }
    settings.update(overrides)
    return Producer(settings)


class DeliveryLog:
    """Collects delivery results so a scenario can state how many writes were acknowledged.

    The callback runs on whichever thread calls poll(), so the counters are guarded by a lock.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.ok = 0
        self.errors: list[str] = []

    def callback(self, err, _msg) -> None:
        with self._lock:
            if err is None:
                self.ok += 1
            else:
                self.errors.append(str(err))


def send(prod: Producer, log: DeliveryLog, topic: str, event: dict, key: str | None,
         max_wait_s: float = 60.0) -> None:
    """Queue one event. produce() is thread-safe, so the concurrent graph can call this."""
    deadline = time.time() + max_wait_s
    while True:
        try:
            prod.produce(topic, value=encode(event),
                         key=key.encode() if key is not None else None,
                         on_delivery=log.callback)
            break
        except BufferError:
            if time.time() > deadline:
                raise RuntimeError("producer queue stayed full: are the brokers reachable?")
            prod.poll(0.1)  # local queue full: let delivery reports drain, then retry
    prod.poll(0)


def flush_and_check(prod: Producer, log: DeliveryLog, expected: int) -> None:
    """Fail loudly unless every event was acknowledged, so no analysis runs on partial data."""
    remaining = prod.flush(60)
    if remaining or log.errors or log.ok != expected:
        raise RuntimeError(f"not every event was acknowledged: expected {expected}, "
                           f"acknowledged {log.ok}, still queued {remaining}, "
                           f"errors {log.errors[:3]}")


def consumer(group: str, **overrides) -> Consumer:
    settings = {
        **config.COMMON,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit by hand, because WHEN we commit is the whole story
    }
    settings.update(overrides)
    return Consumer(settings)


def check(msg) -> bool:
    """True if `msg` carries a record. Skips harmless end-of-partition notices, raises on the rest."""
    if msg is None:
        return False
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            return False
        raise RuntimeError(msg.error())
    return True


def read_all(topic: str, isolation: str = "read_uncommitted", expect: int | None = None,
             first_wait_s: float = 30.0, quiet_s: float = 2.5, max_s: float = 90.0) -> list[dict]:
    """Read every message currently in `topic`, from the start, without joining a group.

    Returns dicts with partition, offset, key and the decoded event, in the order the
    consumer received them. With `expect` it reads until that many messages have arrived and
    raises if they do not; without it, it stops once the topic has been quiet for `quiet_s`
    seconds (needed when aborted transactions hide some messages).
    """
    c = consumer(f"reader-{uuid.uuid4().hex[:8]}", **{"isolation.level": isolation})
    try:
        partitions = c.list_topics(topic, timeout=10).topics[topic].partitions
        c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
        out: list[dict] = []
        wait = first_wait_s
        started = last = time.time()
        while time.time() - last < wait and time.time() - started < max_s:
            if expect is not None and len(out) >= expect:
                break
            msg = c.poll(0.2)
            if not check(msg):
                continue
            out.append({"partition": msg.partition(), "offset": msg.offset(),
                        "key": msg.key().decode() if msg.key() is not None else None,
                        "event": decode(msg.value())})
            wait = quiet_s if expect is None else first_wait_s
            last = time.time()
        if expect is not None and len(out) != expect:
            raise RuntimeError(f"read {len(out)} of {expect} expected messages from {topic}")
        return out
    finally:
        c.close()
