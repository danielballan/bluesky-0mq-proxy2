import signal
import subprocess
import time

import pytest
import zmq


def dealer(ctx, addrs, name, hwm=1000):
    """Connect a DEALER standing in for the required Consumer `name`."""
    sock = ctx.socket(zmq.DEALER)
    sock.set_hwm(hwm)
    sock.rcvtimeo = 5000
    sock.setsockopt(zmq.ROUTING_ID, name.encode())
    sock.connect(addrs.router)
    return sock


def connect(ctx, addrs, names, hwm=1000, dealer_hwm=None):
    """Connect a DEALER per name, and a PUSH standing in for the Producer."""
    dealers = [
        dealer(ctx, addrs, name, hwm if dealer_hwm is None else dealer_hwm)
        for name in names
    ]
    push = ctx.socket(zmq.PUSH)
    push.set_hwm(hwm)
    push.sndtimeo = 500
    push.connect(addrs.pull)
    return dealers, push


def fill(push):
    """Send until blocked. Returns the number sent."""
    sent = 0
    try:
        while True:
            push.send(b"x" * 100)
            sent += 1
    except zmq.Again:
        return sent


def per_consumer(proxy, name):
    """One of the Proxy's per-Consumer metrics, as {consumer: value}."""
    (metric,) = [m for m in proxy.metrics() if m.name == name]
    return {labels["consumer"]: value for _, labels, value in metric.samples}


def test_fan_out_and_backpressure(start_proxy, ctx, addrs):
    start_proxy(required=("a", "b"), hwm=10)
    dealers, push = connect(ctx, addrs, ["a", "b"], hwm=10)
    for i in range(5):
        push.send(b"%d" % i)
    for sock in dealers:
        assert [sock.recv() for _ in range(5)] == [b"0", b"1", b"2", b"3", b"4"]
    # The Consumers stop reading: fill() would never return without backpressure.
    assert fill(push) > 0


def test_holds_messages_for_absent_required_consumer(start_proxy, ctx, addrs):
    """Messages wait for a required Consumer, and nobody runs ahead of it."""
    proxy, _ = start_proxy(required=("a", "b"), hwm=10)
    (a,), push = connect(ctx, addrs, ["a"], hwm=10)
    for i in range(3):
        push.send(b"%d" % i)
    # a has taken the message b has not, and nothing further.
    assert a.recv() == b"0"
    assert not a.poll(500)
    assert per_consumer(proxy, "proxy_consumer_connected") == {"a": 1, "b": 0}
    blocked = per_consumer(proxy, "proxy_send_blocked_seconds")
    assert blocked["a"] == 0.0
    assert blocked["b"] > 0.0
    # b connects, and everything flows to both, in order.
    b = dealer(ctx, addrs, "b", hwm=10)
    assert [b.recv() for _ in range(3)] == [b"0", b"1", b"2"]
    assert [a.recv() for _ in range(2)] == [b"1", b"2"]
    assert per_consumer(proxy, "proxy_consumer_connected") == {"a": 1, "b": 1}
    assert per_consumer(proxy, "proxy_send_blocked_seconds")["b"] == 0.0
    assert per_consumer(proxy, "proxy_send_blocked_seconds_total")["b"] > 0.0


@pytest.mark.parametrize("stalled", [False, True], ids=["idle", "stalled-consumer"])
def test_stop_from_another_thread(stalled, start_proxy, ctx, addrs):
    proxy, thread = start_proxy(required=("a",) if stalled else (), hwm=10, linger=0.5)
    if stalled:
        _, push = connect(ctx, addrs, ["a"], hwm=10)
        fill(push)  # The Proxy is now blocked sending to a, which never reads.
    start = time.monotonic()
    proxy.stop()
    while thread.is_alive():  # Also while shutting down: harmless.
        proxy.stop()
        thread.join(0.01)
    assert time.monotonic() - start < 2
    proxy.stop()  # Harmless once stopped.


@pytest.mark.parametrize(
    "dealer_hwm",
    [
        1000,
        pytest.param(
            10,
            marks=pytest.mark.xfail(
                reason="libzmq drops the message pending at a Consumer whose "
                "queue is full when its connection closes, so a Consumer that "
                "is behind when the Proxy exits loses one message. Seen with "
                "libzmq 4.3.5.",
                strict=False,
            ),
        ),
    ],
    ids=["consumer-keeping-up", "consumer-queue-full"],
)
def test_sigterm_delivers_queued_messages(spawn, ctx, addrs, dealer_hwm):
    args = [
        "--pull", addrs.pull, "--router", addrs.router, "--ack", addrs.ack,
        "--required", "a", "--hwm", "10",
    ]
    proxy = spawn("proxy", *args)
    (sock,), push = connect(ctx, addrs, ["a"], hwm=10, dealer_hwm=dealer_hwm)
    for i in range(15):
        push.send(b"%d" % i)
    time.sleep(0.3)
    proxy.send_signal(signal.SIGTERM)
    assert proxy.wait(10) == 0
    received = []
    while sock.poll(500):
        received.append(sock.recv())
    assert received == [b"%d" % i for i in range(15)]


def test_no_pub_optional(spawn, addrs, tmp_path):
    """--no-pub-optional starts the Proxy without a socket for optional Consumers."""
    log = tmp_path / "proxy.log"
    with open(log, "w") as stderr:
        spawn(
            "proxy", "--pull", addrs.pull, "--router", addrs.router, "--ack", addrs.ack,
            "--no-pub-optional",
            stderr=stderr,
        )
    deadline = time.monotonic() + 10
    while "Proxy started" not in log.read_text():
        assert time.monotonic() < deadline
        time.sleep(0.05)
    assert "pub_optional=None" in log.read_text()
    # Not together with an address for it.
    both = spawn(
        "proxy", "--pub-optional", addrs.pub_optional, "--no-pub-optional",
        stderr=subprocess.DEVNULL,
    )
    assert both.wait(10) == 2


def test_sigterm_with_stalled_consumer_is_bounded_by_linger(spawn, ctx, addrs):
    args = [
        "--pull", addrs.pull, "--router", addrs.router, "--ack", addrs.ack,
        "--required", "a", "--hwm", "10", "--linger", "1",
    ]
    proxy = spawn("proxy", *args)
    (sock,), push = connect(ctx, addrs, ["a"], hwm=10)
    fill(push)
    start = time.monotonic()
    proxy.send_signal(signal.SIGTERM)
    assert proxy.wait(10) == 0
    assert time.monotonic() - start < 3
