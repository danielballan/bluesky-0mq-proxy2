"""The Wrapper: adds context to documents between the Producer and the Proxy."""

import json
import time

import pytest
import zmq
from conftest import run


@pytest.fixture
def wired(start_wrapper, ctx, addrs):
    """A Wrapper and sockets standing in for the Producer (push) and Proxy (pull)."""

    def wired(**kwargs):
        wrapper, _ = start_wrapper(**kwargs)
        pull = ctx.socket(zmq.PULL)
        pull.rcvtimeo = 5000
        pull.bind(addrs.pull)
        push = ctx.socket(zmq.PUSH)
        push.sndtimeo = 500
        push.connect(addrs.wrap)
        return wrapper, push, pull

    return wired


def document(context):
    envelope = {"name": "start", "doc": {"uid": "s1"}, "context": context}
    return [b"document", b'{"uuid": "p", "seq": 1}', json.dumps(envelope).encode()]


def test_wraps_documents_and_passes_checkpoints(wired):
    wrapper, push, pull = wired(context={"username": "wrapped", "tag": "t"})

    # The Wrapper's context wins a conflict; other entries survive.
    push.send_multipart(document({"username": "original", "mine": 1}))
    kind, header, payload = pull.recv_multipart()
    assert kind == b"document"
    assert header == b'{"uuid": "p", "seq": 1}'  # Untouched.
    envelope = json.loads(payload)
    assert envelope["name"] == "start"
    assert envelope["doc"] == {"uid": "s1"}
    assert envelope["context"] == {"username": "wrapped", "tag": "t", "mine": 1}

    # Checkpoints pass through byte for byte.
    checkpoint = [b"checkpoint", b'{"uuid": "p", "seq": 1}', b'{"counter": 7}']
    push.send_multipart(checkpoint)
    assert pull.recv_multipart() == checkpoint

    # Messages that cannot be parsed pass as they came, and are counted.
    for frames in [
        [b"document", b"{}", b"not json"],
        [b"document", b"{}", b'"not an object"'],
        [b"document", b"only two frames"],
        [b"bogus", b"{}", b"{}"],
    ]:
        push.send_multipart(frames)
        assert pull.recv_multipart() == frames
    counts = {m.name: m.samples[0][2] for m in wrapper.metrics()}
    assert counts["wrapper_documents_wrapped_total"] == 1
    assert counts["wrapper_documents_unwrappable_total"] == 2  # The parse failures.
    assert counts["wrapper_messages_forwarded_total"] == 6


def test_callable_context_is_called_per_document(wired):
    stamps = iter(["one", "two"])
    _, push, pull = wired(context=lambda: {"stamp": next(stamps)})
    for expected in ["one", "two"]:
        push.send_multipart(document({}))
        envelope = json.loads(pull.recv_multipart()[2])
        assert envelope["context"] == {"stamp": expected}


def test_stop_while_blocked(start_wrapper, ctx, addrs):
    """stop() returns promptly although nothing is taking messages downstream."""
    wrapper, thread = start_wrapper(hwm=10, linger=0.5)  # Nothing bound at addrs.pull.
    push = ctx.socket(zmq.PUSH)
    push.set_hwm(10)
    push.sndtimeo = 500
    push.connect(addrs.wrap)
    try:
        while True:
            push.send(b"x" * 100)
    except zmq.Again:
        pass
    start = time.monotonic()
    wrapper.stop()
    thread.join(10)
    assert not thread.is_alive()
    assert time.monotonic() - start < 2


def test_pipeline_with_wrapper(start_proxy, start_wrapper, run_consumer, make_producer, addrs):
    """End to end: documents, checkpoints and backpressure traverse the Wrapper."""
    start_proxy(required=("a",))
    wrapper, _ = start_wrapper(context={"username": "wrapped", "tag": "t"})
    received = []
    run_consumer("a", received.append)
    producer = make_producer(
        ["a"], push_address=addrs.wrap, context={"username": "original", "mine": 1}
    )
    producer.wait_for_consumers(timeout=10)  # The handshake crosses the Wrapper too.
    run(producer, 1)
    producer.flush(timeout=10)
    assert [e["name"] for e in received] == ["start", "event", "stop"]
    assert all(
        e["context"] == {"username": "wrapped", "tag": "t", "mine": 1} for e in received
    )
    assert producer.losses() == {"a": 0}
    counts = {m.name: m.samples[0][2] for m in wrapper.metrics()}
    assert counts["wrapper_documents_wrapped_total"] == 3


def test_cli(spawn, ctx, addrs):
    """The command line takes --context as JSON."""
    spawn(
        "wrapper", "--pull", addrs.wrap, "--push", addrs.pull,
        "--context", '{"username": "w"}',
    )
    pull = ctx.socket(zmq.PULL)
    pull.rcvtimeo = 10000
    pull.bind(addrs.pull)
    push = ctx.socket(zmq.PUSH)
    push.sndtimeo = 5000
    push.connect(addrs.wrap)
    push.send_multipart(document({"mine": 1}))
    envelope = json.loads(pull.recv_multipart()[2])
    assert envelope["context"] == {"username": "w", "mine": 1}
