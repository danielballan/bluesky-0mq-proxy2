"""Run count([det], 5) and send the documents through the Proxy.

Start a Proxy and a Consumer first, each in its own terminal:

    uv run bluesky-0mq-proxy2
    uv run bluesky-0mq-proxy2-consumer

then run this script:

    uv run python examples/demo.py

The Consumer prints the documents. The script waits until the Consumer has
received them all, prints the metrics Prometheus would scrape, and exits.
"""

import logging
import urllib.request

from bluesky import RunEngine
from bluesky.plans import count
from ophyd.sim import det

from bluesky_0mq_proxy2.metrics import MetricsServer
from bluesky_0mq_proxy2.producer import Producer

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)

producer = Producer(
    "ipc:///tmp/bluesky-0mq-proxy2-in",
    "ipc:///tmp/bluesky-0mq-proxy2-ack",
    consumers=["stdout"],  # The demo Consumer's default name.
    context={"username": "demo"},
)
metrics = MetricsServer(producer)
RE = RunEngine()
RE.subscribe(producer)
try:
    (uid,) = RE(count([det], 5))
    producer.flush(timeout=10)
    print(f"Run {uid} delivered. Lags: {producer.lags()}")
    # The script is brief, so scrape the endpoint once to show it.
    with urllib.request.urlopen(f"http://127.0.0.1:{metrics.port}/metrics") as response:
        print(response.read().decode())
finally:
    metrics.close()
    producer.close()
