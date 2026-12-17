"""A Wrapper that adds context to documents on their way to the Proxy."""

import argparse
import json
import logging
import signal
import time

import zmq

from . import metrics
from .metrics import Metric
from .serialization import safe_json_dump

logger = logging.getLogger("bluesky_0mq_proxy2")

# Milliseconds a send to the Proxy may block before the Wrapper checks for a
# request to stop.
SEND_TIMEOUT = 100
# Under a steady stream of messages, how many to forward between checks for
# a request to stop.
STOP_CHECK_INTERVAL = 1000


class Wrapper:
    """Forward messages from a Producer to the Proxy, adding context to documents.

    Binds a PULL socket for the Producer and connects a PUSH socket to the
    Proxy, so it drops into the chain without changing either end. The
    `context` (e.g., username, access tags, token(s)) is merged into each
    document envelope's `"context"`, over the Producer's own entries on a
    conflict: what the Wrapper stamps, the Producer cannot override.
    CHECKPOINT messages pass through as they came, as does any message that
    cannot be parsed (logged and counted, never dropped). Backpressure flows
    through: when the Proxy's queue is full, the Wrapper stops reading, and
    the Producer eventually blocks.

    Parameters
    ----------
    pull_address : str
        Address to bind the PULL socket to, for the Producer, such as
        `"ipc:///tmp/bluesky-0mq-proxy2-wrap"`.
    push_address : str
        Address of the Proxy's PULL socket.
    context : dict or callable, optional
        Entries to merge into each document's `"context"`, or a zero-argument
        callable returning them, called per document (so a token can rotate).
        Every Consumer receives them, so they can carry signatures but must
        not carry secrets. By default, none: documents are still parsed and
        re-serialized, with no entries added.
    hwm : int, optional
        High-water mark, in messages, of each socket.
    linger : float, optional
        Seconds allowed at shutdown to forward messages already received.
        Anything left after that is discarded.

    Examples
    --------
    Run until another thread calls `wrapper.stop()`.

    >>> wrapper = Wrapper("ipc:///tmp/wrap", "ipc:///tmp/in", {"username": "dallan"})
    >>> wrapper.start()  # blocks

    Serve its metrics (documents wrapped, time blocked) to Prometheus with
    `MetricsServer(wrapper, port=9100)` from `bluesky_0mq_proxy2.metrics`,
    before `start`.
    """

    def __init__(self, pull_address, push_address, context=None, hwm=1000, linger=5.0):
        self.pull_address = pull_address
        self.push_address = push_address
        self.hwm = hwm
        self.linger = linger
        if callable(context):
            self._context = context
        else:
            static = dict(context or {})
            self._context = lambda: static
        self._ctx = zmq.Context()
        self._control_address = f"inproc://control-{id(self)}"
        self._pending = None  # Frames received but not yet sent to the Proxy
        self._forwarded = 0  # Messages and bytes forwarded
        self._bytes = 0
        self._wrapped = 0  # Documents that had context merged in
        self._unwrappable = 0  # Documents forwarded as they came
        self._blocked_since = None  # Monotonic time the pending send first failed
        self._blocked_seconds = 0.0  # Total time spent blocked sending
        try:
            self._pull = self._ctx.socket(zmq.PULL)
            self._pull.set_hwm(hwm)
            self._pull.bind(pull_address)

            self._push = self._ctx.socket(zmq.PUSH)
            self._push.set_hwm(hwm)
            self._push.sndtimeo = SEND_TIMEOUT
            self._push.connect(push_address)

            self._control = self._ctx.socket(zmq.PULL)
            self._control.bind(self._control_address)
        except BaseException:
            self._ctx.destroy(linger=0)
            raise

    def start(self):
        """Forward messages until `stop` is called, then shut down.

        Blocks. On return, the sockets are closed and the Wrapper cannot be
        started again.
        """
        logger.info(
            "Wrapper started: pull=%s push=%s hwm=%d linger=%.1fs",
            self.pull_address,
            self.push_address,
            self.hwm,
            self.linger,
        )
        try:
            self._forward()
        finally:
            self._shutdown()

    def stop(self):
        """Ask the running Wrapper to shut down.

        Returns at once, without waiting for shutdown to finish. Safe to call
        from a signal handler or from another thread, and while the Proxy is
        not taking messages. Does nothing once the Wrapper is shutting down.
        """
        try:
            with self._ctx.socket(zmq.PUSH) as sock:
                # Never hold up the context's termination. Over inproc, the
                # message is in the control socket's queue once sent.
                sock.linger = 0
                sock.connect(self._control_address)
                sock.send(b"TERMINATE", zmq.NOBLOCK)
        except zmq.ZMQError:
            pass  # The context is terminating or terminated.

    def _forward(self):
        poller = zmq.Poller()
        poller.register(self._pull, zmq.POLLIN)
        poller.register(self._control, zmq.POLLIN)
        since_control_check = 0
        while True:
            if self._pending is None:
                # Take messages as long as there are any; poll (a system
                # call) only when there are none. Check for a stop request
                # at least every STOP_CHECK_INTERVAL messages.
                try:
                    self._receive(flags=zmq.NOBLOCK)
                except zmq.Again:
                    events = dict(poller.poll())
                    since_control_check = 0
                    if self._control in events and self._stop_requested():
                        return
                    continue
                since_control_check += 1
                if since_control_check >= STOP_CHECK_INTERVAL:
                    since_control_check = 0
                    if self._stop_requested():
                        return
            try:
                self._push.send_multipart(self._pending, copy=False)
            except zmq.Again:
                # The Proxy's queue is full. Keep trying, but notice stop().
                if self._blocked_since is None:
                    self._blocked_since = time.monotonic()
                if self._stop_requested():
                    return
            else:
                self._count_forwarded()

    def _receive(self, flags=0):
        """Take the next message and wrap it."""
        self._pending = self._wrap(self._pull.recv_multipart(copy=False, flags=flags))

    def _wrap(self, frames):
        """Return the frames to forward: documents get the context merged in."""
        if len(frames) != 3 or frames[0].bytes != b"document":
            return frames  # Checkpoints, and anything unforeseen, pass as they came.
        try:
            envelope = json.loads(frames[2].bytes)
            context = envelope.get("context")
            if not isinstance(context, dict):
                context = {}
            context.update(self._context())
            envelope["context"] = context
            payload = safe_json_dump(envelope)
        except Exception:
            self._unwrappable += 1
            logger.exception(
                "Could not wrap document payload %.200r; forwarding it as it came",
                bytes(frames[2].buffer[:200]),
            )
            return frames
        self._wrapped += 1
        return [frames[0], frames[1], payload]

    def _count_forwarded(self):
        if self._blocked_since is not None:
            self._blocked_seconds += time.monotonic() - self._blocked_since
            self._blocked_since = None
        self._forwarded += 1
        self._bytes += sum(len(frame) for frame in self._pending)
        self._pending = None

    def metrics(self):
        """Return this Wrapper's metrics, a list of `bluesky_0mq_proxy2.metrics.Metric`."""
        blocked_since = self._blocked_since  # Read once: another thread may clear it.
        blocked_now = 0.0 if blocked_since is None else time.monotonic() - blocked_since

        def single(value):
            return [("", {}, value)]

        return [
            Metric(
                "wrapper_messages_forwarded_total",
                "counter",
                "Messages forwarded from the Producer to the Proxy.",
                single(self._forwarded),
            ),
            Metric(
                "wrapper_bytes_forwarded_total",
                "counter",
                "Bytes forwarded to the Proxy, after wrapping.",
                single(self._bytes),
            ),
            Metric(
                "wrapper_documents_wrapped_total",
                "counter",
                "Documents that had the context merged into their envelope.",
                single(self._wrapped),
            ),
            Metric(
                "wrapper_documents_unwrappable_total",
                "counter",
                "Documents forwarded as they came because their payload "
                "could not be parsed.",
                single(self._unwrappable),
            ),
            Metric(
                "wrapper_send_blocked_seconds_total",
                "counter",
                "Seconds spent blocked sending to the Proxy because its "
                "queue was full.",
                single(self._blocked_seconds),
            ),
            Metric(
                "wrapper_send_blocked_seconds",
                "gauge",
                "Seconds the current send has been blocked; 0 if not blocked.",
                single(blocked_now),
            ),
        ]

    def _stop_requested(self):
        while self._control.poll(0):
            if self._control.recv() == b"TERMINATE":
                return True
        return False

    def _shutdown(self):
        """Forward what the Producer already sent, then close everything.

        The Proxy has until `linger` seconds from now to take it, so a
        stalled Proxy cannot hang shutdown.
        """
        logger.info("Wrapper shutting down")
        deadline = time.monotonic() + self.linger

        def remaining_ms():
            return max(0, int((deadline - time.monotonic()) * 1000))

        forwarded = 0
        timed_out = False
        try:
            while remaining_ms() and (self._pending is not None or self._pull.poll(0)):
                if self._pending is None:
                    self._receive()
                self._push.sndtimeo = remaining_ms()
                self._push.send_multipart(self._pending, copy=False)
                self._count_forwarded()
                forwarded += 1
        except zmq.Again:
            timed_out = True
        if timed_out or self._pending is not None or self._pull.poll(0):
            logger.warning(
                "Shutdown timed out after %.1fs; discarding messages not yet "
                "forwarded (is the Proxy taking messages?)",
                self.linger,
            )
        logger.info("Forwarded %d messages received before shutdown", forwarded)
        self._pull.close(linger=0)
        self._control.close(linger=0)
        self._push.close(linger=remaining_ms())
        self._ctx.term()
        logger.info("Wrapper stopped")


def main():
    """Run a Wrapper from the command line until SIGINT or SIGTERM."""
    parser = argparse.ArgumentParser(
        prog="bluesky-0mq-proxy2-wrapper",
        description="Add context to documents on their way from a bluesky "
        "Producer to the Proxy.",
    )
    parser.add_argument(
        "--pull",
        default="ipc:///tmp/bluesky-0mq-proxy2-wrap",
        help="address to bind for the Producer (default: %(default)s)",
    )
    parser.add_argument(
        "--push",
        default="ipc:///tmp/bluesky-0mq-proxy2-in",
        help="address of the Proxy's PULL socket (default: %(default)s)",
    )
    parser.add_argument(
        "--context",
        default="{}",
        help="JSON object to merge into each document's context "
        "(default: %(default)s)",
    )
    parser.add_argument(
        "--hwm",
        type=int,
        default=1000,
        help="high-water mark of each socket, in messages (default: %(default)s)",
    )
    parser.add_argument(
        "--linger",
        type=float,
        default=5.0,
        help="seconds allowed at shutdown to deliver messages already "
        "received (default: %(default)s)",
    )
    metrics.add_arguments(parser)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    context = json.loads(args.context)
    if not isinstance(context, dict):
        parser.error("--context must be a JSON object")
    wrapper = Wrapper(args.pull, args.push, context, args.hwm, args.linger)
    server = metrics.serve_from_arguments(wrapper, args)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: wrapper.stop())
    try:
        wrapper.start()
    finally:
        if server is not None:
            server.close()


if __name__ == "__main__":
    main()
