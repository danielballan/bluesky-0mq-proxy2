import json
import signal
from types import SimpleNamespace

import pytest
import zmq

PRODUCER = "producer-1"


def header(seq, producer=PRODUCER):
    return json.dumps({"uuid": producer, "seq": seq}).encode()


def document(push, seq, name, doc):
    envelope = {"name": name, "doc": doc, "context": {"username": "dallan"}}
    push.send_multipart([b"document", header(seq), json.dumps(envelope).encode()])


def checkpoint(push, seq, counter, producer=PRODUCER):
    payload = json.dumps({"counter": counter}).encode()
    push.send_multipart([b"checkpoint", header(seq, producer), payload])


def receive_ack(ack, timeout=5000):
    """Return the next confirmation, skipping hellos and the Proxy's status."""
    while True:
        assert ack.poll(timeout), "Consumer never confirmed"
        kind, payload = ack.recv_multipart()
        if kind == b"checkpoint":
            return json.loads(payload)
        assert kind in (b"hello", b"proxy")


@pytest.fixture
def wired(start_proxy, spawn_consumer, ctx, addrs):
    """A Proxy, a Consumer named printer, and sockets standing in for a Producer.

    Returns a namespace with the Consumer `process` and `output` path, the
    `push` and `ack` sockets, and the Consumer's `first` confirmation.
    """
    start_proxy(required=("printer",))
    process, output = spawn_consumer("printer")
    ack = ctx.socket(zmq.PULL)
    ack.bind(addrs.ack)
    push = ctx.socket(zmq.PUSH)
    push.connect(addrs.pull)
    # The Proxy holds the checkpoint until the Consumer connects.
    checkpoint(push, 0, 1)
    first = receive_ack(ack)
    return SimpleNamespace(process=process, output=output, push=push, ack=ack, first=first)


def test_prints_documents_and_confirms_checkpoints(wired):
    assert wired.first["consumer"] == "printer"
    assert wired.first["uuid"] == PRODUCER
    assert wired.first["before"] == 0
    assert wired.first["lost"] == 0
    assert wired.first["optional"] is False

    docs = [
        ("start", {"uid": "s1", "plan_name": "count"}),
        ("event", {"seq_num": 1, "data": {"x": 1.5}}),
        ("stop", {"run_start": "s1", "exit_status": "success"}),
    ]
    for seq, (name, doc) in enumerate(docs, start=1):
        document(wired.push, seq, name, doc)
    wired.push.send_multipart([b"bogus", header(3), b"{}"])  # Logged and skipped.
    wired.push.send_multipart([b"document", b"{}"])  # Malformed: logged and skipped.
    checkpoint(wired.push, 3, 99)

    # Confirmed after the documents before it, which are therefore printed.
    confirmation = receive_ack(wired.ack)
    assert confirmation["counter"] == 99
    assert confirmation["instance"] == wired.first["instance"]
    assert confirmation["lost"] == 0

    wired.process.send_signal(signal.SIGTERM)
    assert wired.process.wait(10) == 0
    assert wired.output.read_text().splitlines() == [
        f"{name}: {json.dumps(doc)}" for name, doc in docs
    ]


def test_reports_missed_and_failed_documents(wired):
    push, ack = wired.push, wired.ack
    document(push, 1, "start", {})
    document(push, 4, "event", {})  # Documents 2 and 3 never arrive.
    checkpoint(push, 4, 1)
    assert receive_ack(ack)["lost"] == 2
    checkpoint(push, 6, 2)  # Documents 5 and 6 never arrive either.
    assert receive_ack(ack)["lost"] == 4
    # The callback (printing) raises on a document without "doc". The
    # Consumer carries on, and counts it as lost.
    push.send_multipart([b"document", header(7), b'{"name": "event"}'])
    document(push, 8, "stop", {})
    checkpoint(push, 8, 3)
    assert receive_ack(ack)["lost"] == 5

    # A new Producer starts a new count, and its documents sent before the
    # Consumer heard from it are reported as `before`.
    checkpoint(push, 10, 1, producer="producer-2")
    confirmation = receive_ack(ack)
    assert confirmation["uuid"] == "producer-2"
    assert confirmation["before"] == 10
    assert confirmation["lost"] == 0

    wired.process.send_signal(signal.SIGTERM)
    assert wired.process.wait(10) == 0
    assert len(wired.output.read_text().splitlines()) == 3
