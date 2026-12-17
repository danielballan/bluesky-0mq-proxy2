"""A Consumer that receives documents from the Proxy and confirms checkpoints.

Messages from the Producer, via the Proxy, have three frames: a kind, a JSON
header, and a JSON payload.

- `[b"document", header, {"name": ..., "doc": ..., "context": {...}}]`
- `[b"checkpoint", header, {"counter": ...}]`

The header is `{"uuid": ..., "seq": ...}`: an id unique to the Producer
process, and the number of documents it has sent so far, counting this one
if it is a document. A gap in `seq` means documents were lost in transit.
When a trace is active in the Producer, the header also carries its W3C
`traceparent` (and `tracestate`), so that the span the Consumer opens
for the document belongs to that trace.

The Consumer confirms a checkpoint by sending `[b"checkpoint", payload]` to
the Producer, where the payload is JSON with:

- `uuid` and `counter`: echoed from the checkpoint
- `consumer`: this Consumer's name
- `instance`: an id unique to this Consumer process, so that the Producer
  can tell a restarted Consumer from one that kept running
- `before`: how many documents the Producer had sent before this instance
  received anything from it
- `lost`: how many documents this instance has missed since then (gaps in
  `seq`) or failed to process (the callback raised)
- `optional`: whether this Consumer was started as optional

Once a second, whether or not it is receiving anything, the Consumer also
sends the Producer `[b"hello", payload]` with `consumer`, `instance` and
`optional`, so that the Producer knows of a Consumer that is running but
gets nothing: one the Proxy does not send to, or one displaced by another
with its name.
"""

import argparse
import bisect
import json
import logging
import signal
import threading
import time
import uuid

import zmq
from opentelemetry import propagate, trace

from . import metrics
from .metrics import Metric, histogram_samples
from .tracing import setup_from_env

logger = logging.getLogger("bluesky_0mq_proxy2")
tracer = trace.get_tracer("bluesky_0mq_proxy2")

# Upper bounds, in seconds, of the histogram of callback durations.
CALLBACK_BUCKETS = (0.001, 0.01, 0.1, 1.0, 10.0)
# Seconds between hello messages to the Producer, and until the next attempt
# when one is refused because no Producer is listening.
HELLO_INTERVAL = 1.0
HELLO_RETRY = 0.1


class Consumer:
    """Receive documents from the Proxy and confirm checkpoints to the Producer.

    A required Consumer connects a DEALER socket, with its name as the
    routing identity, to the Proxy's ROUTER socket, which holds documents
    for it while it is behind or away. One process per name: a newcomer
    with the same name takes the stream over. An optional one connects a
    SUB socket to the Proxy's PUB socket instead.

    Parameters
    ----------
    proxy_address : str
        Address of the Proxy's ROUTER socket, or, with `optional`, of its
        PUB socket.
    ack_address : str
        Address of the Producer's PULL socket, for checkpoint confirmations.
    name : str
        Name sent with each confirmation, so the Producer can tell Consumers
        apart, and claimed as the routing identity unless `optional`. Each
        running Consumer needs its own name.
    hwm : int, optional
        High-water mark of the receiving socket, in messages.
    optional : bool, optional
        Whether this Consumer is optional (named in the Producer's
        `optional_consumers` and connected to the Proxy's PUB socket).
        Missed documents are then expected, and logged at INFO rather
        than ERROR. The Producer warns if it disagrees.

    Attributes
    ----------
    instance : str
        Id of this Consumer process, sent with each confirmation.

    Examples
    --------
    >>> consumer = Consumer("ipc:///tmp/out", "ipc:///tmp/ack", "printer")
    >>> consumer.run(lambda envelope: print(envelope["name"]))  # blocks

    To embed a Consumer in a larger program, run it in a thread and call
    `stop` from another. Serve its metrics (documents processed, callback
    durations) to Prometheus with `MetricsServer(consumer, port=9100)`
    from `bluesky_0mq_proxy2.metrics`.
    """

    def __init__(self, proxy_address, ack_address, name, hwm=1000, optional=False):
        if not name:
            raise ValueError("name must not be empty")
        self.proxy_address = proxy_address
        self.ack_address = ack_address
        self.name = name
        self.optional = optional
        self.instance = str(uuid.uuid4())
        # Per Producer (by uuid): the last seq received, how many documents it
        # had sent before the first message received here, and how many have
        # been missed or failed since.
        self._producer = None
        self._last_seq = 0
        self._before = 0
        self._lost = 0
        self._processed_by_name = {}  # Document name -> number processed
        self._callback_seconds = 0.0  # Time in the callback: total, and per bucket
        self._callback_counts = [0] * (len(CALLBACK_BUCKETS) + 1)
        self._missed_total = 0  # Documents not received, over all Producers
        self._failed_total = 0  # Documents the callback raised on
        self._confirmed_total = 0
        self._stopping = threading.Event()
        self._ctx = zmq.Context()
        if optional:
            self._socket = self._ctx.socket(zmq.SUB)
            self._socket.subscribe(b"")
        else:
            self._socket = self._ctx.socket(zmq.DEALER)
            self._socket.setsockopt(zmq.ROUTING_ID, name.encode())
        self._socket.set_hwm(hwm)
        self._socket.connect(proxy_address)
        self._ack = self._ctx.socket(zmq.PUSH)
        self._ack.connect(ack_address)
        # Hellos are worth nothing late: with no Producer listening, they
        # are refused rather than queued for the next one.
        self._hello = self._ctx.socket(zmq.PUSH)
        self._hello.setsockopt(zmq.IMMEDIATE, 1)
        self._hello.connect(ack_address)
        self._next_hello = 0.0

    def run(self, callback):
        """Pass each document envelope to `callback` until `stop` or Ctrl+C.

        A checkpoint is confirmed once `callback` has returned for every
        document before it, so the Producer takes a confirmation to mean that
        those documents have been processed. A `callback` that only queues
        the document for another thread confirms more than has happened.
        If `callback` raises, the exception is logged and the document is
        reported to the Producer as lost, like one never received.

        Each call runs in a span named `bluesky_0mq_proxy2.consume`,
        a child of the span that was active in the Producer when the document
        was sent, if any. Returns once stopped; the sockets are then closed
        and the Consumer cannot be run again.

        Parameters
        ----------
        callback : callable
            Called with each envelope, a dict with keys `"name"`, `"doc"`
            and `"context"` (whatever the Producer was given, possibly empty).
        """
        logger.info(
            "Consumer %r started: proxy=%s ack=%s instance=%s optional=%s",
            self.name,
            self.proxy_address,
            self.ack_address,
            self.instance,
            self.optional,
        )
        try:
            while not self._stopping.is_set():
                self._say_hello()
                if not self._socket.poll(100):
                    continue
                frames = self._socket.recv_multipart()
                try:
                    kind, header, payload = frames
                    header = json.loads(header)
                    producer, seq = header["uuid"], int(header["seq"])
                except (ValueError, KeyError, TypeError):
                    logger.warning("Ignoring malformed message %r", frames[:2])
                    continue
                if kind == b"document":
                    self._track(producer, seq, is_document=True)
                    self._process(callback, header, seq, payload)
                elif kind == b"checkpoint":
                    self._track(producer, seq, is_document=False)
                    self._confirm(producer, payload)
                else:
                    logger.warning("Ignoring message of unknown kind %r", kind)
        except KeyboardInterrupt:
            pass
        finally:
            self._ctx.destroy(linger=0)
            logger.info("Consumer %r stopped", self.name)

    def stop(self):
        """Ask `run` to return. Safe to call from another thread."""
        self._stopping.set()

    def _say_hello(self):
        """Tell the Producer, every HELLO_INTERVAL, that this process is running."""
        now = time.monotonic()
        if now < self._next_hello:
            return
        self._next_hello = now + HELLO_INTERVAL
        hello = {"consumer": self.name, "instance": self.instance, "optional": self.optional}
        try:
            self._hello.send_multipart(
                [b"hello", json.dumps(hello).encode()], flags=zmq.NOBLOCK
            )
        except zmq.Again:
            # No Producer is listening, or not yet: try again soon.
            self._next_hello = now + HELLO_RETRY

    def _process(self, callback, header, seq, payload):
        start = time.monotonic()
        try:
            envelope = json.loads(payload)
            name = envelope["name"]
            attributes = {
                "messaging.system": "zeromq",
                "messaging.operation.type": "process",
                "messaging.destination.name": self.proxy_address,
                "messaging.message.body.size": len(payload),
                "bluesky.document.name": name,
                "bluesky_0mq_proxy2.consumer": self.name,
                "bluesky_0mq_proxy2.seq": seq,
            }
            with tracer.start_as_current_span(
                "bluesky_0mq_proxy2.consume",
                context=propagate.extract(header),
                kind=trace.SpanKind.CONSUMER,
                attributes=attributes,
            ):
                callback(envelope)
        except Exception:
            # Carry on, but make sure the Producer hears of it.
            logger.exception("Failed to process document %d; reporting it as lost", seq)
            self._lost += 1
            self._failed_total += 1
            return
        elapsed = time.monotonic() - start
        self._processed_by_name[name] = self._processed_by_name.get(name, 0) + 1
        self._callback_seconds += elapsed
        self._callback_counts[bisect.bisect_left(CALLBACK_BUCKETS, elapsed)] += 1

    def metrics(self):
        """Return this Consumer's metrics, a list of `bluesky_0mq_proxy2.metrics.Metric`."""
        return [
            Metric(
                "consumer_documents_processed_total",
                "counter",
                "Documents passed to the callback, by document name.",
                [
                    ("", {"document": name}, count)
                    for name, count in sorted(self._processed_by_name.items())
                ],
            ),
            Metric(
                "consumer_callback_seconds",
                "histogram",
                "Time the callback took per document.",
                histogram_samples(CALLBACK_BUCKETS, self._callback_counts, self._callback_seconds),
            ),
            Metric(
                "consumer_documents_missed_total",
                "counter",
                "Documents this Consumer did not receive: sent before it "
                "connected, or skipped in transit (by seq, so exact).",
                [("", {}, self._missed_total)],
            ),
            Metric(
                "consumer_documents_failed_total",
                "counter",
                "Documents the callback raised an exception on.",
                [("", {}, self._failed_total)],
            ),
            Metric(
                "consumer_checkpoints_confirmed_total",
                "counter",
                "Checkpoints confirmed to the Producer.",
                [("", {}, self._confirmed_total)],
            ),
        ]

    def _track(self, producer, seq, is_document):
        """Count documents skipped, by `seq`, per Producer."""
        if producer != self._producer:
            # The first message from this Producer, which may have restarted.
            self._producer = producer
            self._last_seq = seq
            self._before = seq - 1 if is_document else seq
            self._lost = 0
            self._missed_total += self._before
            if self._before:
                logger.log(
                    self._loss_level,
                    "Producer %s had sent %d documents before this Consumer "
                    "received anything from it",
                    producer,
                    self._before,
                )
            return
        # A document's seq is one more than the previous message's; a
        # checkpoint repeats it.
        gap = seq - self._last_seq - (1 if is_document else 0)
        if gap > 0:
            self._lost += gap
            self._missed_total += gap
            logger.log(
                self._loss_level,
                "Missed %d documents from Producer %s (seq %d to %d)",
                gap,
                producer,
                self._last_seq + 1,
                self._last_seq + gap,
            )
        self._last_seq = max(self._last_seq, seq)

    @property
    def _loss_level(self):
        # Expected of an optional Consumer; a fault for a required one.
        return logging.INFO if self.optional else logging.ERROR

    def _confirm(self, producer, payload):
        try:
            counter = json.loads(payload)["counter"]
        except (ValueError, KeyError, TypeError):
            logger.warning("Ignoring malformed checkpoint %r", payload)
            return
        ack = {
            "uuid": producer,
            "counter": counter,
            "consumer": self.name,
            "instance": self.instance,
            "before": self._before,
            "lost": self._lost,
            "optional": self.optional,
        }
        # Never block: a required Consumer stuck here would stall the Proxy
        # and so the Producer. A dropped confirmation only shows up as lag.
        try:
            self._ack.send_multipart(
                [b"checkpoint", json.dumps(ack).encode()], flags=zmq.NOBLOCK
            )
            self._confirmed_total += 1
        except zmq.Again:
            logger.warning("Could not confirm checkpoint %s to Producer", counter)


def print_envelope(envelope):
    """Print a document envelope as one line: its name, then the document."""
    print(f"{envelope['name']}: {json.dumps(envelope['doc'])}", flush=True)


def main():
    """Run a Consumer that prints documents to stdout until SIGINT or SIGTERM."""
    parser = argparse.ArgumentParser(
        prog="bluesky-0mq-proxy2-consumer",
        description="Print documents received from the Proxy to stdout.",
        epilog="Unless --optional, this Consumer is required: if it stops "
        "reading, the Proxy and then the RunEngine block. That includes stdout "
        "blocking: do not pipe it into a pager such as less, or into anything "
        "that may stop reading. Redirect it to a file instead.",
    )
    parser.add_argument(
        "--proxy",
        help="address of the Proxy's ROUTER socket, or of its PUB socket with "
        "--optional (default: ipc:///tmp/bluesky-0mq-proxy2-out, or "
        "-out-optional with --optional)",
    )
    parser.add_argument(
        "--optional",
        action="store_true",
        help="this Consumer is optional: connect to the Proxy's PUB socket, "
        "and expect to miss documents when behind",
    )
    parser.add_argument(
        "--ack",
        default="ipc:///tmp/bluesky-0mq-proxy2-ack",
        help="address of the Producer's socket for checkpoint confirmations "
        "(default: %(default)s)",
    )
    parser.add_argument(
        "--name",
        default="stdout",
        help="name sent with checkpoint confirmations (default: %(default)s)",
    )
    parser.add_argument(
        "--hwm",
        type=int,
        default=1000,
        help="high-water mark of the receiving socket, in messages (default: %(default)s)",
    )
    metrics.add_arguments(parser)
    args = parser.parse_args()
    # Logs go to stderr, documents to stdout.
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    if args.proxy is None:
        suffix = "-optional" if args.optional else ""
        args.proxy = f"ipc:///tmp/bluesky-0mq-proxy2-out{suffix}"
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    setup_from_env(service_name=f"bluesky-0mq-proxy2-consumer-{args.name}")
    consumer = Consumer(args.proxy, args.ack, args.name, args.hwm, optional=args.optional)
    server = metrics.serve_from_arguments(consumer, args)
    try:
        consumer.run(print_envelope)
    finally:
        if server is not None:
            server.close()


if __name__ == "__main__":
    main()
