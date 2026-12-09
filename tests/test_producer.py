import signal
import threading
import time

import numpy as np
import pytest
from conftest import wait_for_consumers

from bluesky_0mq_proxy2.producer import Producer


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
