import json
import threading
import time

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from bluesky_0mq_proxy2.consumer import Consumer
from bluesky_0mq_proxy2.producer import BlockedError

# A tracer provider can be installed once per process.
EXPORTER = InMemorySpanExporter()
PROVIDER = TracerProvider()
PROVIDER.add_span_processor(SimpleSpanProcessor(EXPORTER))
trace.set_tracer_provider(PROVIDER)
tracer = trace.get_tracer("test")


@pytest.fixture
def spans():
    EXPORTER.clear()

    def spans(name):
        return [s for s in EXPORTER.get_finished_spans() if s.name == f"bluesky_0mq_proxy2.{name}"]

    return spans


@pytest.fixture
def run_consumer(addrs):
    """Run a Consumer in a thread; ``callback`` is called with each envelope."""
    consumers = []

    def run_consumer(name, callback, hwm=1000):
        consumer = Consumer(addrs.pub, addrs.ack, name, hwm=hwm)
        thread = threading.Thread(target=consumer.run, args=(callback,), daemon=True)
        thread.start()
        consumers.append((consumer, thread))
        return consumer

    yield run_consumer
    for consumer, thread in consumers:
        consumer.stop()
        thread.join(10)
        assert not thread.is_alive()


def test_consumer_spans_join_the_producers_trace(start_proxy, run_consumer, make_producer, spans):
    start_proxy()
    received = []
    run_consumer("a", received.append)
    producer = make_producer(["a"], context={"username": "dallan"})
    producer.wait_for_consumers(timeout=10)

    with tracer.start_as_current_span("plan") as plan:
        producer("start", {"uid": "s1"})
        producer("stop", {"run_start": "s1"})
        producer.flush(timeout=5)
    producer("start", {"uid": "s2"})  # No span active.
    producer.flush(timeout=5)

    assert [e["name"] for e in received] == ["start", "stop", "start"]
    assert received[0]["context"] == {"username": "dallan"}
    trace_id = plan.get_span_context().trace_id
    consumed = spans("consume")
    assert [s.attributes["bluesky.document.name"] for s in consumed] == ["start", "stop", "start"]
    assert consumed[0].parent.span_id == plan.get_span_context().span_id
    assert consumed[0].context.trace_id == trace_id
    assert consumed[1].context.trace_id == trace_id
    assert consumed[2].parent is None  # Its own trace.
    assert consumed[0].kind == trace.SpanKind.CONSUMER
    assert consumed[0].attributes["messaging.system"] == "zeromq"
    assert consumed[0].attributes["bluesky_0mq_proxy2.consumer"] == "a"
    assert consumed[0].attributes["bluesky_0mq_proxy2.seq"] == 1
    assert consumed[0].attributes["messaging.message.body.size"] > 0

    (flush,) = [s for s in spans("flush") if s.context.trace_id == trace_id]
    assert flush.parent.span_id == plan.get_span_context().span_id
    assert flush.attributes["bluesky_0mq_proxy2.consumers"] == ("a",)
    assert len(spans("wait_for_consumers")) == 1
    assert spans("blocked") == []


def test_blocked_send_is_a_span(start_proxy, run_consumer, make_producer, spans):
    start_proxy(hwm=10)
    release = threading.Event()

    def stall(envelope):
        release.wait()

    run_consumer("a", stall, hwm=10)
    # Checkpoints often enough that lags() notices the stall within the block.
    producer = make_producer(["a"], hwm=10, block_timeout=1, checkpoint_interval=0.1)
    producer.wait_for_consumers(timeout=10)

    # The Consumer's callback never returns, so the queues fill and the
    # Producer blocks until block_timeout.
    with pytest.raises(BlockedError):
        for i in range(10_000):
            producer("event", {"seq_num": i})
    release.set()
    (blocked,) = spans("blocked")
    assert blocked.attributes["bluesky_0mq_proxy2.consumers_behind"] == ("a",)
    assert blocked.end_time - blocked.start_time >= 0.9e9  # ns
    assert blocked.status.status_code == trace.StatusCode.ERROR
    assert blocked.events[0].name == "exception"


def test_header_carries_traceparent(start_proxy, ctx, addrs, make_producer):
    """What the Consumer gets: a W3C traceparent in the header, when traced."""
    import zmq

    start_proxy()
    sub = ctx.socket(zmq.SUB)
    sub.subscribe(b"")
    sub.connect(addrs.pub)
    producer = make_producer(["a"], checkpoint_interval=0.1)
    # Not waiting for the Consumer named a: read the handshake checkpoints.
    deadline = time.monotonic() + 10
    while True:
        assert time.monotonic() < deadline
        with tracer.start_as_current_span("plan") as plan:
            producer.checkpoint()
        if sub.poll(200):
            break
    _, header, _ = sub.recv_multipart()
    header = json.loads(header)
    trace_id = f"{plan.get_span_context().trace_id:032x}"
    assert header["traceparent"].split("-")[1] == trace_id
