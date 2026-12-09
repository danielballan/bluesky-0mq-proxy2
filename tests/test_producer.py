import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import numpy as np
import pytest
from conftest import Runner, wait_for_consumers
from prometheus_client.parser import text_string_to_metric_families

from bluesky_0mq_proxy2.metrics import MetricsServer
from bluesky_0mq_proxy2.producer import BlockedError, Producer


def run(producer, n_events):
    producer("start", {"uid": "s1"})
    for i in range(n_events):
        producer("event", {"seq_num": i + 1, "data": {"x": np.float64(i), "img": np.zeros((2, 2))}})
    producer("stop", {"run_start": "s1"})


@pytest.mark.parametrize(
    "consumers, error", [([], ValueError), ("a", TypeError)], ids=["empty", "str"]
)
def test_invalid_consumers(addrs, consumers, error):
    with pytest.raises(error):
        Producer(addrs.pull, addrs.ack, consumers)


def test_context_must_not_shadow_envelope(addrs):
    with pytest.raises(ValueError):
        Producer(addrs.pull, addrs.ack, ["a"], context={"name": "x"})


def test_block_timeout_must_be_positive(addrs):
    with pytest.raises(ValueError):
        Producer(addrs.pull, addrs.ack, ["a"], block_timeout=0)


@pytest.mark.parametrize(
    "escape, kwargs, error",
    [("block_timeout", {"block_timeout": 1}, BlockedError), ("close", {}, RuntimeError)],
    ids=["block_timeout", "close"],
)
def test_blocked_send_can_be_escaped(escape, kwargs, error, start_proxy, spawn_consumer, make_producer):
    start_proxy(hwm=10)
    a, _ = spawn_consumer("a")
    producer = make_producer(["a"], hwm=10, **kwargs)
    wait_for_consumers(producer)
    a.send_signal(signal.SIGSTOP)
    start = time.monotonic()
    sender = Runner(run, producer, 20_000)
    if escape == "close":
        sender.join(1)
        assert sender.is_alive()
        producer.close(linger=0)
    sender.join(5)
    assert not sender.is_alive()
    assert time.monotonic() - start < 5
    assert isinstance(sender.exception, error)
    a.send_signal(signal.SIGCONT)


def test_flush_lags_and_backpressure(start_proxy, spawn_consumer, make_producer):
    start_proxy()
    consumers = {name: spawn_consumer(name) for name in ("a", "b")}
    producer = make_producer(["a", "b"], context={"username": "dallan"}, checkpoint_interval=0.1)
    wait_for_consumers(producer)

    run(producer, 3)
    producer.flush(timeout=5)
    assert producer.lags() == {"a": 0.0, "b": 0.0}

    # Stall b. The stop document sends a checkpoint, so lags() sees it.
    b, _ = consumers["b"]
    b.send_signal(signal.SIGSTOP)
    run(producer, 3)
    time.sleep(1)
    lags = producer.lags()
    assert lags["a"] == 0.0
    assert lags["b"] >= 0.9
    with pytest.raises(TimeoutError, match=r"\['b'\]"):
        producer.flush(timeout=1)
    producer.flush(timeout=1, consumers=["a"])

    # A long run blocks while b is stalled, and finishes once it resumes.
    big = threading.Thread(target=run, args=(producer, 20_000))
    big.start()
    big.join(3)
    assert big.is_alive()
    b.send_signal(signal.SIGCONT)
    big.join(60)
    assert not big.is_alive()
    producer.flush(timeout=30)
    assert producer.lags() == {"a": 0.0, "b": 0.0}

    # Nothing lost: 3 runs of (start, events, stop).
    for proc, output in consumers.values():
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(10) == 0
        lines = output.read_text().splitlines()
        assert len(lines) == 5 + 5 + 20_002
        assert lines[1] == 'event: {"seq_num": 1, "data": {"x": 0.0, "img": [[0.0, 0.0], [0.0, 0.0]]}}'


def test_missing_and_unknown_consumers(start_proxy, spawn_consumer, make_producer, caplog):
    start_proxy()
    spawn_consumer("a")
    spawn_consumer("intruder")
    producer = make_producer(["a", "ghost"], warn_after=0.5)
    wait_for_consumers(producer, consumers=["a"])

    run(producer, 1)
    time.sleep(0.5)
    lags = producer.lags()
    assert lags["a"] == 0.0
    assert lags["ghost"] > 0  # Lagging, though it never connected.

    with pytest.raises(ValueError, match="typo"):
        producer.flush(consumers=["typo"])
    with pytest.raises(TimeoutError, match=r"\['ghost'\]"):
        producer.flush(timeout=1.2)
    assert "flush has waited" in caplog.text
    assert caplog.text.count("unknown Consumer 'intruder'") == 1


def test_producer_does_not_import_http_server():
    code = "import sys, bluesky_0mq_proxy2.producer; print('http.server' in sys.modules)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.stdout.strip() == "False"


def test_metrics_endpoint(start_proxy, spawn_consumer, make_producer):
    weird = 'we"ird\\name'  # Exercises label escaping. Never connects.
    start_proxy()
    spawn_consumer("a")
    producer = make_producer(["a", weird])
    server = MetricsServer(producer)
    wait_for_consumers(producer, consumers=["a"])
    run(producer, 2)
    producer.flush(timeout=5, consumers=["a"])

    url = f"http://127.0.0.1:{server.port}"
    with urllib.request.urlopen(f"{url}/metrics") as response:
        assert response.headers["Content-Type"].startswith("text/plain; version=0.0.4")
        text = response.read().decode()
    samples = {
        (s.name, s.labels.get("consumer")): s.value
        for family in text_string_to_metric_families(text)
        for s in family.samples
    }
    assert samples[("bluesky_0mq_proxy2_consumer_lag_seconds", "a")] == 0.0
    assert samples[("bluesky_0mq_proxy2_consumer_lag_seconds", weird)] > 0
    assert samples[("bluesky_0mq_proxy2_documents_sent_total", None)] == 4
    assert (
        samples[("bluesky_0mq_proxy2_checkpoints_sent_total", None)]
        == producer.checkpoints_sent
    )

    with pytest.raises(urllib.error.HTTPError, match="404"):
        urllib.request.urlopen(f"{url}/")
    server.close()
    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(f"{url}/metrics", timeout=2)


def test_warns_while_blocked_without_proxy(start_proxy, make_producer, caplog):
    producer = make_producer(["a"], hwm=10, warn_after=0.2)
    sender = threading.Thread(target=run, args=(producer, 20))
    sender.start()
    sender.join(1)
    assert sender.is_alive()
    assert "Blocked sending to the Proxy" in caplog.text
    # Once a Proxy starts, queued messages drain (no Consumers, so PUB drops them).
    start_proxy()
    sender.join(10)
    assert not sender.is_alive()
