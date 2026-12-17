"""A 0MQ proxy that forwards messages from a Producer to Consumers."""

import argparse
import json
import logging
import signal
import time

import zmq

from . import metrics
from .metrics import Metric

logger = logging.getLogger("bluesky_0mq_proxy2")

# Milliseconds a send to a required Consumer whose queue is full may block
# before the Proxy reads its ROUTER socket and checks for a request to stop.
# Short, because a Consumer that died is only discarded when the socket is
# read, and a replacement that connects before then is ignored as a duplicate.
SEND_TIMEOUT = 5
# Milliseconds between attempts to send to a required Consumer that is not
# connected. Waiting for it, the Proxy polls the socket, which reads it.
ABSENT_RETRY = 100
# Under a steady stream of messages, how many to forward between checks for
# a request to stop.
STOP_CHECK_INTERVAL = 1000
# Seconds between status reports to the Producer, and until the next attempt
# when one is refused because no Producer is listening.
STATUS_INTERVAL = 1.0
STATUS_RETRY = 0.1


class Proxy:
    """Forward messages from a Producer to any number of Consumers.

    Binds a PULL socket for the Wrapper and a ROUTER socket for the required
    Consumers, which connect with their name as the routing identity. Every
    message is sent to every required name. While one's queue is full, or it
    is not connected, the Proxy stops forwarding, and the Producer eventually
    blocks (backpressure). A PUB socket, for optional Consumers, drops
    instead, so that they never hold up the RunEngine.

    Parameters
    ----------
    pull_address : str
        Address to bind the PULL socket to, for the Wrapper, such as
        `"ipc:///tmp/bluesky-0mq-proxy2-in"`.
    router_address : str
        Address to bind the ROUTER socket to, for required Consumers.
    required : iterable of str, optional
        Names of the required Consumers (0...N). One process per name: a
        second one with a name in use is ignored. By default, none.
    hwm : int, optional
        High-water mark, in messages, of each socket (per Consumer, on the
        ROUTER socket). Messages are also buffered elsewhere (other sockets,
        the kernel), so this does not bound the total number held.
    linger : float, optional
        Seconds allowed at shutdown to forward messages already received and
        deliver them to Consumers. Anything left after that is discarded.
    pub_optional_address : str, optional
        Address to bind a PUB socket to, for optional Consumers (see
        `Producer`). Every message goes there too. By default, none.
    ack_address : str, optional
        Address of the Producer's socket for checkpoint confirmations. Once
        a second the Proxy reports there, as `[b"proxy", payload]`, the names
        of its required Consumers and which of them it is waiting for, so
        that the Producer can say what holds it up and warn when the names
        it was given differ. By default, nothing is reported.

    Examples
    --------
    Run until another thread calls `proxy.stop()`.

    >>> proxy = Proxy("ipc:///tmp/in", "ipc:///tmp/out", ["tiled-writer"])
    >>> proxy.start()  # blocks

    Serve its metrics (messages forwarded, time blocked per Consumer) to
    Prometheus with `MetricsServer(proxy, port=9100)` from
    `bluesky_0mq_proxy2.metrics`, before `start`.
    """

    def __init__(
        self,
        pull_address,
        router_address,
        required=(),
        hwm=1000,
        linger=5.0,
        pub_optional_address=None,
        ack_address=None,
    ):
        if isinstance(required, str):
            raise TypeError("required must be an iterable of names, not a str")
        self.required = tuple(dict.fromkeys(required))  # Deduplicated, in order.
        if any(not name for name in self.required):
            raise ValueError("Consumer names must not be empty")
        self.pull_address = pull_address
        self.router_address = router_address
        self.pub_optional_address = pub_optional_address
        self.ack_address = ack_address
        self.hwm = hwm
        self.linger = linger
        self._next_status = 0.0  # Monotonic time the next status report is due
        self._identities = {name: name.encode() for name in self.required}
        self._ctx = zmq.Context()
        self._control_address = f"inproc://control-{id(self)}"
        self._pending = None  # Frames received but not yet sent to every required Consumer
        self._unsent = []  # Required names the pending message has not reached
        self._forwarded = 0  # Messages and bytes forwarded
        self._bytes = 0
        self._blocked_since = {}  # Name -> monotonic time its pending send first failed
        self._blocked_seconds = dict.fromkeys(self.required, 0.0)
        # Name -> whether it was connected at the last send to it. False
        # until the first send succeeds.
        self._connected = dict.fromkeys(self.required, False)
        self._warned_senders = set()
        try:
            self._pull = self._ctx.socket(zmq.PULL)
            self._pull.set_hwm(hwm)
            self._pull.bind(pull_address)

            self._router = self._ctx.socket(zmq.ROUTER)
            self._router.set_hwm(hwm)
            # For backpressure, fail rather than drop when a Consumer is
            # absent (EHOSTUNREACH) or its queue is full (EAGAIN).
            self._router.setsockopt(zmq.ROUTER_MANDATORY, 1)
            # No ROUTER_HANDOVER: a second Consumer with a name in use is
            # ignored, so it cannot take the stream from the first.
            self._router.sndtimeo = SEND_TIMEOUT
            self._router.bind(router_address)

            # For optional Consumers: a PUB that drops (the default) when a
            # Consumer's queue is full, so sending to it never blocks.
            self._pub_optional = None
            if pub_optional_address is not None:
                self._pub_optional = self._ctx.socket(zmq.PUB)
                self._pub_optional.set_hwm(hwm)
                self._pub_optional.bind(pub_optional_address)

            # Status reports are worth nothing late: with no Producer
            # listening, they are refused rather than queued for the next.
            self._status = None
            if ack_address is not None:
                self._status = self._ctx.socket(zmq.PUSH)
                self._status.setsockopt(zmq.IMMEDIATE, 1)
                self._status.connect(ack_address)

            self._control = self._ctx.socket(zmq.PULL)
            self._control.bind(self._control_address)
        except BaseException:
            self._ctx.destroy(linger=0)
            raise
        # While every unsent Consumer is absent: wake on a stop request, or
        # on ROUTER input, which must be drained so that the poll does not
        # return at once forever.
        self._blocked_poller = zmq.Poller()
        self._blocked_poller.register(self._control, zmq.POLLIN)
        self._blocked_poller.register(self._router, zmq.POLLIN)

    def start(self):
        """Forward messages until `stop` is called, then shut down.

        Blocks. On return, the sockets are closed and the Proxy cannot be
        started again.
        """
        logger.info(
            "Proxy started: pull=%s router=%s required=%s pub_optional=%s ack=%s "
            "hwm=%d linger=%.1fs",
            self.pull_address,
            self.router_address,
            list(self.required),
            self.pub_optional_address,
            self.ack_address,
            self.hwm,
            self.linger,
        )
        try:
            self._forward()
        finally:
            self._shutdown()

    def stop(self):
        """Ask the running Proxy to shut down.

        Returns at once, without waiting for shutdown to finish. Safe to call
        from a signal handler or from another thread, and while a Consumer
        is stalled. Does nothing once the Proxy is shutting down.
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
        poller = zmq.Poller()  # While idle: wake on input or a stop request.
        poller.register(self._pull, zmq.POLLIN)
        poller.register(self._router, zmq.POLLIN)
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
                    self._report()
                    # While idle, wake when the next status report is due.
                    timeout = None
                    if self._status is not None:
                        timeout = max(1, int((self._next_status - time.monotonic()) * 1000))
                    events = dict(poller.poll(timeout))
                    since_control_check = 0
                    if self._router in events:
                        self._drain_router()
                    if self._control in events and self._stop_requested():
                        return
                    continue
                since_control_check += 1
                if since_control_check >= STOP_CHECK_INTERVAL:
                    since_control_check = 0
                    self._drain_router()
                    self._report()
                    if self._stop_requested():
                        return
            if not self._send_pending():
                # A Consumer's queue is full, or it is not connected. Keep
                # trying, but notice stop().
                self._report()
                if self._stop_requested():
                    return

    def _report(self):
        """Tell the Producer, every STATUS_INTERVAL, whom the Proxy requires and awaits."""
        if self._status is None:
            return
        now = time.monotonic()
        if now < self._next_status:
            return
        self._next_status = now + STATUS_INTERVAL
        status = {
            "required": list(self.required),
            "waiting": {
                name: "queue full" if self._connected[name] else "not connected"
                for name in self._blocked_since
            },
        }
        try:
            self._status.send_multipart(
                [b"proxy", json.dumps(status).encode()], flags=zmq.NOBLOCK
            )
        except zmq.Again:
            # No Producer is listening, or not yet: try again soon.
            self._next_status = now + STATUS_RETRY

    def _receive(self, flags=0):
        """Take the next message, and send it to optional Consumers at once."""
        self._pending = self._pull.recv_multipart(copy=False, flags=flags)
        self._unsent = list(self.required)
        if self._pub_optional is not None:
            self._pub_optional.send_multipart(self._pending, copy=False)

    def _send_pending(self):
        """Send the pending message to the required Consumers it has not reached.

        Tries each once without blocking. If any remain, waits: on one whose
        queue is full, by letting the send block until there is room, up to
        SEND_TIMEOUT; with only absent ones, on the control socket, up to
        ABSENT_RETRY.
        Returns whether the message has now reached every required Consumer,
        counting and clearing it if so.
        """
        self._unsent = [n for n in self._unsent if not self._try_send(n, flags=zmq.NOBLOCK)]
        if self._unsent:
            # Reading the socket is what lets 0MQ finish discarding a dead
            # Consumer's connection, and so accept its replacement.
            self._drain_router()
            name = next((n for n in self._unsent if self._connected[n]), None)
            if name is not None:
                if self._try_send(name):  # Blocks up to the socket's sndtimeo.
                    self._unsent.remove(name)
            else:
                events = dict(self._blocked_poller.poll(ABSENT_RETRY))
                if self._router in events:
                    self._drain_router()
        if self._unsent:
            return False
        self._count_forwarded()
        return True

    def _try_send(self, name, flags=0):
        """Try to send the pending message to one Consumer; say whether it took it."""
        try:
            self._router.send_multipart(
                [self._identities[name], *self._pending], flags=flags, copy=False
            )
        except zmq.Again:  # Connected, but its queue is full.
            self._mark_blocked(name, connected=True)
            return False
        except zmq.ZMQError as error:
            if error.errno != zmq.EHOSTUNREACH:  # Not connected.
                raise
            self._mark_blocked(name, connected=False)
            return False
        self._connected[name] = True
        since = self._blocked_since.pop(name, None)
        if since is not None:
            self._blocked_seconds[name] += time.monotonic() - since
        return True

    def _mark_blocked(self, name, connected):
        self._connected[name] = connected
        if name not in self._blocked_since:
            self._blocked_since[name] = time.monotonic()
            logger.info(
                "Waiting for Consumer %r, which is %s",
                name,
                "connected but not keeping up" if connected else "not connected",
            )

    def _count_forwarded(self):
        self._forwarded += 1
        self._bytes += sum(len(frame) for frame in self._pending)
        self._pending = None

    def _drain_router(self):
        # Consumers have nothing to say to the Proxy; discard stray messages.
        while True:
            try:
                frames = self._router.recv_multipart(zmq.NOBLOCK)
            except zmq.Again:
                return
            identity = bytes(frames[0]) if frames else b""
            if identity not in self._warned_senders:
                self._warned_senders.add(identity)
                logger.warning("Discarding unexpected message from Consumer %r", identity)

    def metrics(self):
        """Return this Proxy's metrics, a list of `bluesky_0mq_proxy2.metrics.Metric`."""
        now = time.monotonic()
        # Copy: the forwarding thread mutates these.
        blocked_since = dict(self._blocked_since)
        blocked_seconds = dict(self._blocked_seconds)
        connected = dict(self._connected)

        def per_consumer(values):
            return [("", {"consumer": name}, value) for name, value in sorted(values.items())]

        def single(value):
            return [("", {}, value)]

        return [
            Metric(
                "proxy_messages_forwarded_total",
                "counter",
                "Messages forwarded to every required Consumer.",
                single(self._forwarded),
            ),
            Metric(
                "proxy_bytes_forwarded_total",
                "counter",
                "Bytes forwarded to every required Consumer.",
                single(self._bytes),
            ),
            Metric(
                "proxy_send_blocked_seconds_total",
                "counter",
                "Seconds spent blocked sending to the Consumer because its "
                "queue was full or it was not connected.",
                per_consumer(blocked_seconds),
            ),
            Metric(
                "proxy_send_blocked_seconds",
                "gauge",
                "Seconds the current send to the Consumer has been blocked; "
                "0 if not blocked.",
                per_consumer(
                    {
                        name: now - blocked_since[name] if name in blocked_since else 0.0
                        for name in self.required
                    }
                ),
            ),
            Metric(
                "proxy_consumer_connected",
                "gauge",
                "Whether the Consumer was connected at the last send to it "
                "(0 before the first).",
                per_consumer({name: int(up) for name, up in connected.items()}),
            ),
        ]

    def _stop_requested(self):
        while self._control.poll(0):
            if self._control.recv() == b"TERMINATE":
                return True
        return False

    def _shutdown(self):
        """Forward what the Producer already sent, then close everything.

        Consumers have until `linger` seconds from now to receive it, so a
        stalled Consumer cannot hang shutdown.
        """
        logger.info("Proxy shutting down")
        deadline = time.monotonic() + self.linger

        def remaining_ms():
            return max(0, int((deadline - time.monotonic()) * 1000))

        forwarded = 0
        timed_out = False
        while self._pending is not None or self._pull.poll(0):
            if self._pending is None:
                self._receive()
            while not self._send_pending():
                if not remaining_ms():
                    timed_out = True
                    break
            if timed_out:
                break
            forwarded += 1
        if timed_out or self._pending is not None or self._pull.poll(0):
            logger.warning(
                "Shutdown timed out after %.1fs; discarding messages not yet "
                "forwarded (a Consumer may be stalled or gone)",
                self.linger,
            )
        logger.info("Forwarded %d messages received before shutdown", forwarded)
        self._pull.close(linger=0)
        self._control.close(linger=0)
        if self._status is not None:
            self._status.close(linger=0)
        if self._pub_optional is not None:
            self._pub_optional.close(linger=remaining_ms())
        self._router.close(linger=remaining_ms())
        self._ctx.term()
        logger.info("Proxy stopped")


def main():
    """Run a Proxy from the command line until SIGINT or SIGTERM."""
    parser = argparse.ArgumentParser(
        prog="bluesky-0mq-proxy2",
        description="Forward messages from a bluesky Producer to Consumers."
    )
    parser.add_argument(
        "--pull",
        default="ipc:///tmp/bluesky-0mq-proxy2-in",
        help="address to bind for the Wrapper (default: %(default)s)",
    )
    parser.add_argument(
        "--router",
        default="ipc:///tmp/bluesky-0mq-proxy2-out",
        help="address to bind for required Consumers (default: %(default)s)",
    )
    parser.add_argument(
        "--required",
        action="append",
        default=[],
        metavar="NAMES",
        help="comma-separated names of the required Consumers; may be "
        "repeated (default: none)",
    )
    optional = parser.add_mutually_exclusive_group()
    optional.add_argument(
        "--pub-optional",
        default="ipc:///tmp/bluesky-0mq-proxy2-out-optional",
        help="address to bind for optional Consumers, which may miss messages "
        "but never block (default: %(default)s)",
    )
    optional.add_argument(
        "--no-pub-optional",
        dest="pub_optional",
        action="store_const",
        const=None,
        default=argparse.SUPPRESS,
        help="bind no socket for optional Consumers",
    )
    parser.add_argument(
        "--ack",
        default="ipc:///tmp/bluesky-0mq-proxy2-ack",
        help="address of the Producer's socket for checkpoint confirmations, "
        "where the Proxy reports which Consumers it requires and is waiting "
        "for (default: %(default)s)",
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
    required = [name for chunk in args.required for name in chunk.split(",") if name]
    proxy = Proxy(
        args.pull, args.router, required, args.hwm, args.linger, args.pub_optional, args.ack
    )
    server = metrics.serve_from_arguments(proxy, args)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: proxy.stop())
    try:
        proxy.start()
    finally:
        if server is not None:
            server.close()


if __name__ == "__main__":
    main()
