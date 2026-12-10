import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import numpy as np
import pytest
from conftest import Runner, caught_up
from prometheus_client.parser import text_string_to_metric_families

from bluesky_0mq_proxy2.metrics import MetricsServer
from bluesky_0mq_proxy2.producer import BlockedError, DataLossError, Producer


def run(producer, n_events):
    producer("start", {"uid": "s1"})
    for i in range(n_events):
        producer("event", {"seq_num": i + 1, "data": {"x": np.float64(i), "img": np.zeros((2, 2))}})
    producer("stop", {"run_start": "s1"})


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"consumers": []}, ValueError),
        ({"consumers": "a"}, TypeError),
        ({"block_timeout": 0}, ValueError),
    ],
    ids=["no-consumers", "consumers-str", "block_timeout-zero"],
)
def test_invalid_arguments(addrs, kwargs, error):
    kwargs = {"consumers": ["a"], **kwargs}
    with pytest.raises(error):
        Producer(addrs.pull, addrs.ack, **kwargs)


def test_flush_lags_and_backpressure(pipeline):
    p = pipeline(["a", "b"], context={"username": "dallan"}, checkpoint_interval=0.1)
    producer = p.producer

    run(producer, 3)
    producer.flush(timeout=5)
    assert caught_up(producer)

    # Stall b. The stop document sends a checkpoint, so lags() sees it.
    b, _ = p.consumers["b"]
    b.send_signal(signal.SIGSTOP)
    run(producer, 3)
    time.sleep(1)
    lags = producer.lags()
    assert lags["a"] < 0.5  # Up to date, but for an idle checkpoint in flight.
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
    assert caught_up(producer)
    assert producer.losses() == {"a": 0, "b": 0}

    # Nothing lost: 3 runs of (start, events, stop).
    for proc, output in p.consumers.values():
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(10) == 0
        lines = output.read_text().splitlines()
        assert len(lines) == 5 + 5 + 20_002
        assert lines[1] == 'event: {"seq_num": 1, "data": {"x": 0.0, "img": [[0.0, 0.0], [0.0, 0.0]]}}'


@pytest.mark.parametrize("missing", ["proxy", "consumer"])
def test_blocks_until_ready(missing, start_proxy, spawn_consumer, make_producer, caplog):
    """The first document waits, with warnings, for the Proxy and every Consumer."""
    if missing == "consumer":
        start_proxy()
    # hwm=1: without a Proxy, the first handshake checkpoint fills the queue.
    producer = make_producer(["a"], hwm=1, warn_after=0.2)
    sender = Runner(run, producer, 2)
    sender.join(1)
    assert sender.is_alive()
    warning = {"proxy": "Blocked sending to the Proxy", "consumer": "to connect: ['a']"}
    assert warning[missing] in caplog.text

    # Once everything is up, the documents go out and all arrive.
    if missing == "proxy":
        start_proxy()
    consumer, output = spawn_consumer("a")
    sender.join(10)
    assert not sender.is_alive()
    assert sender.exception is None
    producer.flush(timeout=5)
    assert producer.losses() == {"a": 0}
    consumer.send_signal(signal.SIGTERM)
    assert consumer.wait(10) == 0
    assert len(output.read_text().splitlines()) == 4


def test_missing_and_unknown_consumers(start_proxy, spawn_consumer, make_producer, caplog):
    start_proxy()
    spawn_consumer("a")
    spawn_consumer("intruder")
    producer = make_producer(["a", "ghost"], warn_after=0.5, block_timeout=1.5)

    # The first document waits for ghost, which never connects.
    with pytest.raises(BlockedError, match=r"\['ghost'\]"):
        run(producer, 1)
    lags = producer.lags()
    assert lags["a"] < 0.5  # Up to date, but for an idle checkpoint in flight.
    assert lags["ghost"] > 0  # Lagging, though it never connected.

    with pytest.raises(ValueError, match="typo"):
        producer.flush(consumers=["typo"])
    with pytest.raises(TimeoutError, match=r"\['ghost'\]"):
        producer.flush(timeout=1.2)
    producer.flush(timeout=5, consumers=["a"])
    assert "flush has waited" in caplog.text
    assert caplog.text.count("unknown Consumer 'intruder'") == 1


def test_restarted_consumer_is_reported(pipeline, spawn_consumer, caplog):
    p = pipeline(["a", "b"], checkpoint_interval=0.1)
    producer = p.producer
    b, b_output = p.consumers["b"]
    run(producer, 3)
    producer.flush(timeout=10)

    # b dies. Documents keep flowing (to a), and are gone for b.
    b.kill()
    b.wait(10)
    run(producer, 3)
    producer.flush(timeout=5, consumers=["a"])
    with pytest.raises(TimeoutError, match=r"\['b'\]"):
        producer.flush(timeout=0.5)

    # b restarts. flush() does not pretend it has everything.
    b, _ = spawn_consumer("b")
    with pytest.raises(DataLossError, match="'b' up to 5") as info:
        producer.flush(timeout=10)
    assert info.value.losses == {"b": 5}
    assert "Consumer 'b' restarted and may have missed 5 documents" in caplog.text
    assert producer.losses() == {"a": 0, "b": 5}
    # Reported once; from here on, b has everything sent since.
    producer.flush(timeout=5)
    run(producer, 3)
    producer.flush(timeout=5)
    assert producer.losses() == {"a": 0, "b": 5}

    b.send_signal(signal.SIGTERM)
    assert b.wait(10) == 0
    assert len(b_output.read_text().splitlines()) == 5 + 5  # Runs 1 and 3


def test_proxy_restart_is_reported(spawn, spawn_consumer, make_producer, addrs):
    """Documents in a Proxy that dies are lost, and the loss is accounted for."""
    proxy_args = ["--pull", addrs.pull, "--pub", addrs.pub, "--hwm", "10"]
    proxy = spawn("proxy", *proxy_args)
    a, output = spawn_consumer("a")
    producer = make_producer(["a"], hwm=10, checkpoint_interval=0.1)
    producer.wait_for_consumers(timeout=10)

    # Stall the Consumer so that the Proxy is holding messages, then kill it.
    a.send_signal(signal.SIGSTOP)
    sender = Runner(run, producer, 2000)
    sender.join(1)
    assert sender.is_alive()
    proxy.kill()
    proxy.wait(10)
    spawn("proxy", *proxy_args)
    a.send_signal(signal.SIGCONT)

    # The Producer and the Consumer reconnect; the run finishes.
    sender.join(30)
    assert not sender.is_alive()
    assert sender.exception is None
    with pytest.raises(DataLossError, match="'a' up to") as info:
        producer.flush(timeout=10)
    lost = info.value.losses["a"]
    assert lost > 0
    assert producer.losses() == {"a": lost}
    producer.flush(timeout=5)

    # Every document not printed is counted as lost.
    a.send_signal(signal.SIGTERM)
    assert a.wait(10) == 0
    assert len(output.read_text().splitlines()) == 2002 - lost


def test_lags_update_while_idle(pipeline):
    p = pipeline(["a"], checkpoint_interval=0.2)
    a, _ = p.consumers["a"]
    time.sleep(0.5)
    assert caught_up(p.producer)
    # No documents are sent, yet a stalled Consumer shows up as lagging.
    a.send_signal(signal.SIGSTOP)
    time.sleep(1)
    assert p.producer.lags()["a"] > 0.5
    a.send_signal(signal.SIGCONT)
    p.producer.flush(timeout=5)
    assert caught_up(p.producer)


@pytest.mark.parametrize(
    "escape, kwargs, error",
    [("block_timeout", {"block_timeout": 1}, BlockedError), ("close", {}, RuntimeError)],
    ids=["block_timeout", "close"],
)
def test_blocked_send_can_be_escaped(escape, kwargs, error, pipeline):
    p = pipeline(["a"], proxy_kwargs={"hwm": 10}, hwm=10, **kwargs)
    a, _ = p.consumers["a"]
    a.send_signal(signal.SIGSTOP)
    start = time.monotonic()
    sender = Runner(run, p.producer, 20_000)
    if escape == "close":
        sender.join(1)
        assert sender.is_alive()
        p.producer.close(linger=0)
    sender.join(5)
    assert not sender.is_alive()
    assert time.monotonic() - start < 5
    assert isinstance(sender.exception, error)
    a.send_signal(signal.SIGCONT)


def test_producer_does_not_import_http_server():
    code = "import sys, bluesky_0mq_proxy2.producer; print('http.server' in sys.modules)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.stdout.strip() == "False"


def test_metrics_endpoint(pipeline):
    weird = 'we"ird\\name'  # Exercises label escaping.
    p = pipeline(["a", weird])
    producer = p.producer
    server = MetricsServer(producer)
    weird_consumer, _ = p.consumers[weird]
    weird_consumer.send_signal(signal.SIGSTOP)  # Lags from here on.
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
    assert samples[("bluesky_0mq_proxy2_consumer_documents_lost_total", "a")] == 0
    assert samples[("bluesky_0mq_proxy2_consumer_documents_lost_total", weird)] == 0
    assert samples[("bluesky_0mq_proxy2_documents_sent_total", None)] == 4
    assert samples[("bluesky_0mq_proxy2_bytes_sent_total", None)] > 0
    assert (
        samples[("bluesky_0mq_proxy2_checkpoints_sent_total", None)]
        == producer.checkpoints_sent
    )

    with pytest.raises(urllib.error.HTTPError, match="404"):
        urllib.request.urlopen(f"{url}/")
    server.close()
    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(f"{url}/metrics", timeout=2)
