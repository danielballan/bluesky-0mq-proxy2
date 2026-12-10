import signal
import time

import pytest
import zmq


def connect(ctx, addrs, n_subs, hwm=1000, sub_hwm=None):
    subs = []
    for _ in range(n_subs):
        sub = ctx.socket(zmq.SUB)
        sub.set_hwm(hwm if sub_hwm is None else sub_hwm)
        sub.subscribe(b"")
        sub.connect(addrs.pub)
        subs.append(sub)
    push = ctx.socket(zmq.PUSH)
    push.set_hwm(hwm)
    push.sndtimeo = 500
    push.connect(addrs.pull)
    # Wait until the Proxy is up and every SUB is subscribed (slow joiner),
    # then drain the probes.
    for sub in subs:
        for _ in range(50):
            push.send(b"probe")
            if sub.poll(100):
                break
        else:
            raise TimeoutError("Proxy never delivered")
    for sub in subs:
        while sub.poll(200):
            sub.recv()
    return subs, push


def fill(push):
    """Send until blocked. Returns the number sent."""
    sent = 0
    try:
        while True:
            push.send(b"x" * 100)
            sent += 1
    except zmq.Again:
        return sent


def test_fan_out(start_proxy, ctx, addrs):
    start_proxy()
    subs, push = connect(ctx, addrs, n_subs=2)
    for i in range(5):
        push.send(b"%d" % i)
    for sub in subs:
        assert [sub.recv() for _ in range(5)] == [b"0", b"1", b"2", b"3", b"4"]


def test_stalled_consumer_blocks_producer(start_proxy, ctx, addrs):
    start_proxy(hwm=10)
    (sub,), push = connect(ctx, addrs, n_subs=1, hwm=10)
    sent = fill(push)  # Would never return without backpressure.
    assert sent > 0


@pytest.mark.parametrize("stalled", [False, True], ids=["idle", "stalled-consumer"])
def test_stop_from_another_thread(stalled, start_proxy, ctx, addrs):
    proxy, thread = start_proxy(hwm=10, linger=0.5)
    if stalled:
        _, push = connect(ctx, addrs, n_subs=1, hwm=10)
        fill(push)  # The Proxy is now blocked sending to the SUB, which never reads.
    start = time.monotonic()
    proxy.stop()
    thread.join(5)
    assert not thread.is_alive()
    assert time.monotonic() - start < 2
    proxy.stop()  # Harmless once stopped.


@pytest.mark.parametrize(
    "sub_hwm",
    [
        1000,
        pytest.param(
            10,
            marks=pytest.mark.xfail(
                reason="libzmq drops the message pending at a SUB whose queue is "
                "full when its connection closes, so a Consumer that is behind "
                "when the Proxy exits loses one message. Seen with libzmq 4.3.5."
            ),
        ),
    ],
    ids=["consumer-keeping-up", "consumer-queue-full"],
)
def test_sigterm_delivers_queued_messages(spawn, ctx, addrs, sub_hwm):
    proxy = spawn("proxy", "--pull", addrs.pull, "--pub", addrs.pub, "--hwm", "10")
    (sub,), push = connect(ctx, addrs, n_subs=1, hwm=10, sub_hwm=sub_hwm)
    for i in range(15):
        push.send(b"%d" % i)
    time.sleep(0.3)
    proxy.send_signal(signal.SIGTERM)
    assert proxy.wait(10) == 0
    received = []
    while sub.poll(500):
        received.append(sub.recv())
    assert received == [b"%d" % i for i in range(15)]


def test_sigterm_with_stalled_consumer_is_bounded_by_linger(spawn, ctx, addrs):
    args = ["--pull", addrs.pull, "--pub", addrs.pub, "--hwm", "10", "--linger", "1"]
    proxy = spawn("proxy", *args)
    (sub,), push = connect(ctx, addrs, n_subs=1, hwm=10)
    fill(push)
    start = time.monotonic()
    proxy.send_signal(signal.SIGTERM)
    assert proxy.wait(10) == 0
    assert time.monotonic() - start < 3
