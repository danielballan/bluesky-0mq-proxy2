import json
import signal
import threading
import time

import pytest
import zmq
from conftest import Runner, caught_up, run

from bluesky_0mq_proxy2.producer import BlockedError, DataLossError, Producer


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"consumers": []}, ValueError),
        ({"consumers": "a"}, TypeError),
        ({"block_timeout": 0}, ValueError),
        ({"optional_consumers": ["a"]}, ValueError),
        ({"max_lag": 0}, ValueError),
    ],
    ids=[
        "no-consumers",
        "consumers-str",
        "block_timeout-zero",
        "required-and-optional",
        "max_lag-zero",
    ],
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

    # Stall b. With no documents flowing, idle checkpoints show it lagging.
    b, _ = p.consumers["b"]
    b.send_signal(signal.SIGSTOP)
    time.sleep(1)
    lags = producer.lags()
    assert lags["a"] < 0.5  # Up to date, but for an idle checkpoint in flight.
    assert lags["b"] > 0.5
    run(producer, 3)  # Fits in the queues.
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


@pytest.mark.parametrize("missing", ["proxy", "consumer", "dead-consumer"])
def test_blocks_until_ready(missing, start_proxy, spawn_consumer, make_producer, caplog):
    """The first document waits, with warnings, for the Proxy and every Consumer.

    With `max_lag`, any document waits for a Consumer that died, rather than
    going to nobody.
    """
    if missing != "proxy":
        start_proxy(required=("a",))
    # hwm=1: without a Proxy, the first handshake checkpoint fills the queue.
    producer = make_producer(["a"], hwm=1, warn_after=0.2, checkpoint_interval=0.1, max_lag=0.5)
    if missing == "dead-consumer":
        consumer, _ = spawn_consumer("a")
        producer.wait_for_consumers(timeout=10)
        consumer.kill()
        consumer.wait(10)
        time.sleep(1)  # Lagging by more than max_lag.
    sender = Runner(run, producer, 2)
    sender.join(1)
    assert sender.is_alive()
    warning = {
        "proxy": "Blocked sending to the Proxy",
        "consumer": "to connect: ['a']",
        "dead-consumer": "to catch up: ['a']",
    }
    assert warning[missing] in caplog.text

    # Once everything is up, the documents go out and all arrive.
    if missing == "proxy":
        start_proxy(required=("a",))
    consumer, output = spawn_consumer("a")
    sender.join(10)
    assert not sender.is_alive()
    assert sender.exception is None
    producer.flush(timeout=5)
    assert producer.losses() == {"a": 0}
    consumer.send_signal(signal.SIGTERM)
    assert consumer.wait(10) == 0
    assert len(output.read_text().splitlines()) == 4


@pytest.mark.parametrize("method", ["wait_for_consumers", "flush"])
def test_timeout_holds_while_send_is_blocked(method, start_proxy, make_producer):
    """The timeout holds once the checkpoints held for an absent Consumer fill the queues."""

    def blocked_sends():
        (metric,) = [m for m in producer.metrics() if m.name == "blocked_total"]
        return metric.samples[0][2]

    start_proxy(required=("a",), hwm=1)
    producer = make_producer(
        ["a"], hwm=1, warn_after=100, block_timeout=0.2, checkpoint_interval=1000
    )
    # The Proxy holds checkpoints for the absent Consumer: send them until
    # every queue is full, as happens by itself given time.
    with pytest.raises(BlockedError, match="Blocked sending"):
        while True:
            producer.checkpoint()
    producer.block_timeout = None  # The default: only `timeout` limits the wait.
    before = blocked_sends()
    start = time.monotonic()
    if method == "wait_for_consumers":
        with pytest.raises(BlockedError, match=r"to connect: \['a'\]"):
            producer.wait_for_consumers(timeout=1)
    else:
        with pytest.raises(TimeoutError, match="Blocked sending"):
            producer.flush(timeout=1)
    assert time.monotonic() - start < 3
    assert blocked_sends() > before  # The wait did end inside a blocked send.


def test_missing_and_unknown_consumers(start_proxy, spawn_consumer, make_producer, addrs, caplog):
    # ghost is required of the Producer but not configured at the Proxy;
    # intruder confirms (via the optional socket) without being configured
    # at the Producer.
    start_proxy(required=("a",), pub_optional_address=addrs.pub_optional)
    spawn_consumer("a")
    spawn_consumer("intruder", optional=True)
    producer = make_producer(
        ["a", "ghost"], warn_after=0.5, block_timeout=1.5, checkpoint_interval=0.2
    )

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

    # A flush waiting for ghost gives up when the Producer is closed.
    flusher = Runner(producer.flush)
    flusher.join(0.5)
    assert flusher.is_alive()
    producer.close(linger=0)
    flusher.join(2)
    assert not flusher.is_alive()
    assert isinstance(flusher.exception, RuntimeError)


def test_restarted_consumer_is_reported(pipeline, spawn_consumer, caplog):
    p = pipeline(["a", "b"], proxy_kwargs={"hwm": 10}, hwm=10, checkpoint_interval=0.1)
    producer = p.producer
    b, b_output = p.consumers["b"]
    run(producer, 3)
    producer.flush(timeout=10)

    # b stalls until the queues fill, then dies: what was queued for it dies
    # with it, and further documents wait for a Consumer named b.
    b.send_signal(signal.SIGSTOP)
    sender = Runner(run, producer, 2000)
    sender.join(2)
    assert sender.is_alive()  # Blocked on b.
    b.kill()
    b.wait(10)

    # b restarts: the run finishes, and flush() does not pretend that the
    # documents queued for the dead instance arrived.
    b, _ = spawn_consumer("b")
    sender.join(30)
    assert not sender.is_alive()
    assert sender.exception is None
    with pytest.raises(DataLossError, match="'b' up to") as info:
        producer.flush(timeout=10)
    lost = info.value.losses["b"]
    assert lost > 0
    assert f"Consumer 'b' restarted and may have missed {lost} documents" in caplog.text
    assert producer.losses() == {"a": 0, "b": lost}
    # Reported once; from here on, b has everything sent since.
    producer.flush(timeout=5)
    run(producer, 3)
    producer.flush(timeout=5)
    assert producer.losses() == {"a": 0, "b": lost}

    b.send_signal(signal.SIGTERM)
    assert b.wait(10) == 0
    # Every document not printed by either instance was counted as lost.
    assert len(b_output.read_text().splitlines()) == 5 + 2002 + 5 - lost


def test_proxy_restart_is_reported(spawn, spawn_consumer, make_producer, addrs):
    """Documents in a Proxy that dies are lost, and the loss is accounted for."""
    proxy_args = [
        "--pull", addrs.pull, "--router", addrs.router, "--ack", addrs.ack,
        "--required", "a", "--hwm", "10",
    ]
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


def test_flush_times_out_behind_a_blocked_send(pipeline):
    """flush from one thread, while a send in another is blocked, keeps to its timeout."""
    p = pipeline(["a"], proxy_kwargs={"hwm": 10}, hwm=10)
    a, _ = p.consumers["a"]
    a.send_signal(signal.SIGSTOP)
    sender = Runner(run, p.producer, 20_000)
    sender.join(1)
    assert sender.is_alive()  # Blocked, holding the Producer's send lock.
    start = time.monotonic()
    with pytest.raises(BlockedError, match="another send"):
        p.producer.flush(timeout=1)
    assert time.monotonic() - start < 3
    a.send_signal(signal.SIGCONT)


def test_odd_confirmations(make_producer, ctx, addrs, caplog):
    """Malformed, duplicate and misconfigured confirmations are survived."""
    producer = make_producer(["a"])
    producer.checkpoint()
    push = ctx.socket(zmq.PUSH)
    push.connect(addrs.ack)

    def confirm(instance, lost, **fields):
        ack = {"uuid": producer.uuid, "consumer": "a", "instance": instance,
               "counter": 1, "before": 0, "lost": lost, "optional": False, **fields}
        push.send_multipart([b"checkpoint", json.dumps(ack).encode()])

    confirm("x", 0, consumer=["a"])  # Unhashable name: once, this killed the thread.
    push.send_multipart([b"bogus", b"{}"])  # Unknown kind, and malformed Proxy status.
    push.send_multipart([b"proxy", b'{"required": [1], "waiting": {}}'])
    # Two Consumers both named a; x lost 4 documents, y none.
    for _ in range(3):
        confirm("x", 4)
        confirm("y", 0)
    confirm("y", 0, optional=True)  # a is required here.
    deadline = time.monotonic() + 5
    while "not started as such" not in caplog.text:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    assert producer.losses() == {"a": 4}
    assert "alternate between two instances" in caplog.text
    assert "Error handling confirmations" in caplog.text
    assert caplog.text.count("Ignoring malformed confirmation") == 2
