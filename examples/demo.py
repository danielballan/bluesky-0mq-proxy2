"""Run count([det], 5) and send the documents through the Wrapper and the Proxy.

Start a Proxy, a Wrapper and a Consumer first, each in its own terminal:

    uv run bluesky-0mq-proxy2 --required stdout
    uv run bluesky-0mq-proxy2-wrapper --context '{"username": "demo"}'
    uv run bluesky-0mq-proxy2-consumer

then run this script:

    uv run python examples/demo.py

The Consumer prints the documents. The script waits until the Consumer has
received them all, prints the metrics Prometheus would scrape, and exits.

With OTEL_EXPORTER_OTLP_ENDPOINT set (for both this script and the Consumer),
the run is one trace: a span for the plan, the Producer's flush under it, and
the Consumer's span for each document.
"""

import logging
import urllib.request

from bluesky import RunEngine
from bluesky.plans import count
from opentelemetry import trace
from ophyd.sim import det

from bluesky_0mq_proxy2.metrics import MetricsServer
from bluesky_0mq_proxy2.producer import Producer
from bluesky_0mq_proxy2.tracing import setup_from_env

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
setup_from_env(service_name="bluesky-0mq-proxy2-demo")
tracer = trace.get_tracer("demo")

producer = Producer(
    "ipc:///tmp/bluesky-0mq-proxy2-wrap",  # The Wrapper, which adds the context.
    "ipc:///tmp/bluesky-0mq-proxy2-ack",
    consumers=["stdout"],  # The demo Consumer's default name.
)
metrics = MetricsServer(producer)
RE = RunEngine()
RE.subscribe(producer)
try:
    with tracer.start_as_current_span("demo plan"):
        (uid,) = RE(count([det], 5))
        producer.flush(timeout=10)
    print(f"Run {uid} delivered. Lags: {producer.lags()}")
    # The script is brief, so scrape the endpoint once to show it.
    with urllib.request.urlopen(f"http://127.0.0.1:{metrics.port}/metrics") as response:
        print(response.read().decode())
finally:
    metrics.close()
    producer.close()
