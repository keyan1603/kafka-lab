"""Where the cluster is and how topics are shaped.

The three EXTERNAL listeners from the setup (ports 29092, 39092, 49092) are the doors that
Windows can reach. Listing all three means the client still finds the cluster if one broker is down.
"""
import os
from pathlib import Path

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092,localhost:39092,localhost:49092")

# Every lab topic is shaped like the "payments" topic from the setup:
# 3 partitions, 3 copies, and a write needs 2 in-sync copies to be accepted.
PARTITIONS = 3
REPLICATION_FACTOR = 3
MIN_INSYNC_REPLICAS = 2

# Windows resolves "localhost" to IPv6 first, but the container ports only answer on IPv4.
# Telling the client to use IPv4 avoids a 2-second timeout on every connection attempt.
COMMON = {"bootstrap.servers": BOOTSTRAP, "broker.address.family": "v4"}

# Results are written next to the repo root, wherever the scenario is started from.
RESULTS_DIR = Path(__file__).resolve().parents[1] / "results"
