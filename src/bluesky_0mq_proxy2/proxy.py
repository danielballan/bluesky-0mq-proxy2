"""A 0MQ proxy that forwards messages from a Producer to Consumers."""

import argparse
import logging
import signal
import time

import zmq

from . import metrics
from .metrics import Metric

logger = logging.getLogger("bluesky_0mq_proxy2")

# Milliseconds a send to Consumers may block before the Proxy checks for a
# request to stop.
SEND_TIMEOUT = 100
# Under a steady stream of messages, how many to forward between checks for
# a request to stop.
STOP_CHECK_INTERVAL = 1000


class Proxy:
    """Forward messages from a Producer to any number of Consumers.

    Binds a PULL socket for the Producer and a PUB socket for Consumers. The
    PUB socket does not drop messages: when any Consumer's queue is full, the
    Proxy stops reading, and the Producer eventually blocks (backpressure).
    A second PUB socket, for optional Consumers, drops instead, so that they
    never hold up the RunEngine.

    Parameters
    ----------
    pull_address : str
        Address to bind the PULL socket to, for the Producer, such as
        `"ipc:///tmp/bluesky-0mq-proxy2-in"`.
    pub_address : str
        Address to bind the PUB socket to, for Consumers.
    hwm : int, optional
        High-water mark, in messages, of each socket. Messages are also buffered
        elsewhere (other sockets, the kernel), so this does not bound the total number held.
    linger : float, optional
        Seconds allowed at shutdown to forward messages already received and
        deliver them to Consumers. Anything left after that is discarded.
    pub_optional_address : str, optional
        Address to bind a second PUB socket to, for optional Consumers (see
        `Producer`). Every message goes to both. By default, none.

    Examples
    --------
    Run until another thread calls `proxy.stop()`.

    >>> proxy = Proxy("ipc:///tmp/in", "ipc:///tmp/out")
    >>> proxy.start()  # blocks

    Serve its metrics (messages forwarded, time blocked) to Prometheus with
    `MetricsServer(proxy, port=9100)` from `bluesky_0mq_proxy2.metrics`, before `start`.
    """

    def __init__(self, pull_address, pub_address, hwm=1000, linger=5.0, pub_optional_address=None):
        self.pull_address = pull_address
        self.pub_address = pub_address
        self.pub_optional_address = pub_optional_address
        self.hwm = hwm
        self.linger = linger
        self._ctx = zmq.Context()
        self._control_address = f"inproc://control-{id(self)}"
        self._pending = None  # Frames received but not yet sent to Consumers
        self._forwarded = 0  # Messages and bytes forwarded
        self._bytes = 0
        self._blocked_since = None  # Monotonic time the pending send first failed
        self._blocked_seconds = 0.0  # Total time spent blocked sending
        try:
            self._pull = self._ctx.socket(zmq.PULL)
            self._pull.set_hwm(hwm)
            self._pull.bind(pull_address)

            self._pub = self._ctx.socket(zmq.PUB)
            self._pub.set_hwm(hwm)
            # For backpressure, block instead of dropping when a Consumer's queue is full.
            self._pub.setsockopt(zmq.XPUB_NODROP, 1)
            self._pub.sndtimeo = SEND_TIMEOUT
            self._pub.bind(pub_address)

            # For optional Consumers: a PUB that drops (the default) when a
            # Consumer's queue is full, so sending to it never blocks.
            self._pub_optional = None
            if pub_optional_address is not None:
                self._pub_optional = self._ctx.socket(zmq.PUB)
                self._pub_optional.set_hwm(hwm)
                self._pub_optional.bind(pub_optional_address)

            self._control = self._ctx.socket(zmq.PULL)
            self._control.bind(self._control_address)
        except BaseException:
            self._ctx.destroy(linger=0)
            raise

    def start(self):
        """Forward messages until `stop` is called, then shut down.

        Blocks. On return, the sockets are closed and the Proxy cannot be
        started again.
        """
        logger.info(
            "Proxy started: pull=%s pub=%s pub_optional=%s hwm=%d linger=%.1fs",
            self.pull_address,
            self.pub_address,
            self.pub_optional_address,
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
        # Not zmq.proxy_steerable: with NODROP, its send to a stalled
        # Consumer blocks indefinitely and the control socket goes unread.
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
                self._pub.send_multipart(self._pending, copy=False)
            except zmq.Again:
                # A Consumer's queue is full. Keep trying, but notice stop().
                if self._blocked_since is None:
                    self._blocked_since = time.monotonic()
                if self._stop_requested():
                    return
            else:
                self._count_forwarded()

    def _receive(self, flags=0):
        """Take the next message, and send it to optional Consumers at once."""
        self._pending = self._pull.recv_multipart(copy=False, flags=flags)
        if self._pub_optional is not None:
            self._pub_optional.send_multipart(self._pending, copy=False)

    def _count_forwarded(self):
        if self._blocked_since is not None:
            self._blocked_seconds += time.monotonic() - self._blocked_since
            self._blocked_since = None
        self._forwarded += 1
        self._bytes += sum(len(frame) for frame in self._pending)
        self._pending = None

    def metrics(self):
        """Return this Proxy's metrics, a list of `bluesky_0mq_proxy2.metrics.Metric`."""
        blocked_since = self._blocked_since  # Read once: another thread may clear it.
        blocked_now = 0.0 if blocked_since is None else time.monotonic() - blocked_since

        def single(value):
            return [("", {}, value)]

        return [
            Metric(
                "proxy_messages_forwarded_total",
                "counter",
                "Messages forwarded from the Producer to Consumers.",
                single(self._forwarded),
            ),
            Metric(
                "proxy_bytes_forwarded_total",
                "counter",
                "Bytes forwarded from the Producer to Consumers.",
                single(self._bytes),
            ),
            Metric(
                "proxy_send_blocked_seconds_total",
                "counter",
                "Seconds spent blocked sending to Consumers because one of "
                "their queues was full.",
                single(self._blocked_seconds),
            ),
            Metric(
                "proxy_send_blocked_seconds",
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

        Consumers have until `linger` seconds from now to receive it, so a
        stalled Consumer cannot hang shutdown.
        """
        logger.info("Proxy shutting down")
        deadline = time.monotonic() + self.linger

        def remaining_ms():
            return max(0, int((deadline - time.monotonic()) * 1000))

        forwarded = 0
        timed_out = False
        try:
            while remaining_ms() and (self._pending is not None or self._pull.poll(0)):
                if self._pending is None:
                    self._receive()
                self._pub.sndtimeo = remaining_ms()
                self._pub.send_multipart(self._pending, copy=False)
                self._count_forwarded()
                forwarded += 1
        except zmq.Again:
            timed_out = True
        if timed_out or self._pending is not None or self._pull.poll(0):
            logger.warning(
                "Shutdown timed out after %.1fs; discarding messages not yet "
                "forwarded (a Consumer may be stalled)",
                self.linger,
            )
        logger.info("Forwarded %d messages received before shutdown", forwarded)
        self._pull.close(linger=0)
        self._control.close(linger=0)
        if self._pub_optional is not None:
            self._pub_optional.close(linger=remaining_ms())
        self._pub.close(linger=remaining_ms())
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
        help="address to bind for the Producer (default: %(default)s)",
    )
    parser.add_argument(
        "--pub",
        default="ipc:///tmp/bluesky-0mq-proxy2-out",
        help="address to bind for Consumers (default: %(default)s)",
    )
    parser.add_argument(
        "--pub-optional",
        default="ipc:///tmp/bluesky-0mq-proxy2-out-optional",
        help="address to bind for optional Consumers, which may miss messages "
        "but never block (default: %(default)s)",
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
    proxy = Proxy(args.pull, args.pub, args.hwm, args.linger, args.pub_optional)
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
