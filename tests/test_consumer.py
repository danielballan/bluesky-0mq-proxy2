import json
import signal

import zmq


def test_prints_documents_and_confirms_checkpoints(start_proxy, spawn_consumer, ctx, addrs):
    start_proxy()
    consumer, output = spawn_consumer("printer")
    ack = ctx.socket(zmq.PULL)
    ack.bind(addrs.ack)
    push = ctx.socket(zmq.PUSH)
    push.connect(addrs.pull)

    def checkpoint(counter):
        payload = json.dumps({"uuid": "test", "counter": counter}).encode()
        push.send_multipart([b"checkpoint", payload])
        return payload

    # Checkpoints are dropped until the Consumer has subscribed.
    counter = 0
    while True:
        counter += 1
        checkpoint(counter)
        if ack.poll(200):
            ack.recv_multipart()
            break
        assert counter < 50, "Consumer never confirmed"

    docs = [
        ("start", {"uid": "s1", "plan_name": "count"}),
        ("event", {"seq_num": 1, "data": {"x": 1.5}}),
        ("stop", {"run_start": "s1", "exit_status": "success"}),
    ]
    for name, doc in docs:
        envelope = {"name": name, "doc": doc, "username": "dallan"}
        push.send_multipart([b"document", json.dumps(envelope).encode()])
    push.send_multipart([b"bogus", b"{}"])  # Logged and skipped.
    payload = checkpoint(counter + 1)

    # Confirmed after the documents before it, which are therefore printed.
    assert ack.poll(5000)
    assert ack.recv_multipart() == [b"checkpoint", payload, b"printer"]

    consumer.send_signal(signal.SIGTERM)
    assert consumer.wait(10) == 0
    assert output.read_text().splitlines() == [
        f"{name}: {json.dumps(doc)}" for name, doc in docs
    ]
