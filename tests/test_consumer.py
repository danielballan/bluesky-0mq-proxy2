import json
import signal

import zmq

PRODUCER = "producer-1"


def header(seq, producer=PRODUCER):
    return json.dumps({"uuid": producer, "seq": seq}).encode()


def document(push, seq, name, doc):
    envelope = {"name": name, "doc": doc, "username": "dallan"}
    push.send_multipart([b"document", header(seq), json.dumps(envelope).encode()])


def checkpoint(push, seq, counter, producer=PRODUCER):
    payload = json.dumps({"counter": counter}).encode()
    push.send_multipart([b"checkpoint", header(seq, producer), payload])


def receive_ack(ack, timeout=5000):
    assert ack.poll(timeout), "Consumer never confirmed"
    kind, payload = ack.recv_multipart()
    assert kind == b"checkpoint"
    return json.loads(payload)


def subscribe(push, ack):
    """Send checkpoints until the Consumer confirms one. Returns the ack."""
    # Checkpoints are dropped until the Consumer has subscribed.
    for counter in range(1, 51):
        checkpoint(push, 0, counter)
        if ack.poll(200):
            return receive_ack(ack)
    raise AssertionError("Consumer never confirmed")


def test_prints_documents_and_confirms_checkpoints(start_proxy, spawn_consumer, ctx, addrs):
    start_proxy()
    consumer, output = spawn_consumer("printer")
    ack = ctx.socket(zmq.PULL)
    ack.bind(addrs.ack)
    push = ctx.socket(zmq.PUSH)
    push.connect(addrs.pull)
    first = subscribe(push, ack)
    assert first["consumer"] == "printer"
    assert first["uuid"] == PRODUCER
    assert first["before"] == 0
    assert first["lost"] == 0

    docs = [
        ("start", {"uid": "s1", "plan_name": "count"}),
        ("event", {"seq_num": 1, "data": {"x": 1.5}}),
        ("stop", {"run_start": "s1", "exit_status": "success"}),
    ]
    for seq, (name, doc) in enumerate(docs, start=1):
        document(push, seq, name, doc)
    push.send_multipart([b"bogus", header(3), b"{}"])  # Logged and skipped.
    push.send_multipart([b"document", b"{}"])  # Malformed: logged and skipped.
    checkpoint(push, 3, 99)

    # Confirmed after the documents before it, which are therefore printed.
    confirmation = receive_ack(ack)
    assert confirmation["counter"] == 99
    assert confirmation["instance"] == first["instance"]
    assert confirmation["lost"] == 0

    consumer.send_signal(signal.SIGTERM)
    assert consumer.wait(10) == 0
    assert output.read_text().splitlines() == [
        f"{name}: {json.dumps(doc)}" for name, doc in docs
    ]


def test_reports_skipped_documents(start_proxy, spawn_consumer, ctx, addrs):
    start_proxy()
    consumer, output = spawn_consumer("printer")
    ack = ctx.socket(zmq.PULL)
    ack.bind(addrs.ack)
    push = ctx.socket(zmq.PUSH)
    push.connect(addrs.pull)
    subscribe(push, ack)

    document(push, 1, "start", {})
    document(push, 4, "event", {})  # Documents 2 and 3 never arrive.
    checkpoint(push, 4, 1)
    assert receive_ack(ack)["lost"] == 2
    checkpoint(push, 6, 2)  # Documents 5 and 6 never arrive either.
    assert receive_ack(ack)["lost"] == 4
    document(push, 7, "stop", {})
    checkpoint(push, 7, 3)
    assert receive_ack(ack)["lost"] == 4

    # A new Producer starts a new count, and its documents sent before the
    # Consumer heard from it are reported as `before`.
    checkpoint(push, 10, 1, producer="producer-2")
    confirmation = receive_ack(ack)
    assert confirmation["uuid"] == "producer-2"
    assert confirmation["before"] == 10
    assert confirmation["lost"] == 0

    consumer.send_signal(signal.SIGTERM)
    assert consumer.wait(10) == 0
    assert len(output.read_text().splitlines()) == 3
