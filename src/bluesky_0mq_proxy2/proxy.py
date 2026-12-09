"""A 0MQ proxy that forwards messages from a Producer to Consumers."""

import argparse
import logging
import signal
import time

import zmq

logger = logging.getLogger("bluesky_0mq_proxy2")


class Proxy:
    """Forward messages from a Producer to any number of Consumers.

    Binds a PULL socket for the Producer and a PUB socket for Consumers. The
    PUB socket does not drop messages: when any Consumer's queue is full, the
    Proxy stops reading, and the Producer eventually blocks (backpressure).

    Parameters
    ----------
    pull_address : str
        Address to bind the PULL socket to, for the Producer, such as
        ``"ipc:///tmp/bluesky-0mq-proxy2-in"``.
    pub_address : str
        Address to bind the PUB socket to, for Consumers.
    hwm : int, optional
        High-water mark, in messages, of each socket. Messages are also
        buffered elsewhere (other sockets, the kernel), so this does not bound
        the total number held.
    linger : float, optional
        Seconds allowed at shutdown to forward messages already received and
        deliver them to Consumers. Anything left after that is discarded.

    Examples
    --------
    Run until another thread calls ``proxy.stop()``.

    >>> proxy = Proxy("ipc:///tmp/in", "ipc:///tmp/out")
    >>> proxy.start()  # blocks
    """

    def __init__(self, pull_address, pub_address, hwm=1000, linger=5.0):
        self.pull_address = pull_address
        self.pub_address = pub_address
        self.hwm = hwm
        self.linger = linger
        self._ctx = zmq.Context()
        self._control_address = f"inproc://control-{id(self)}"
        try:
            self._pull = self._ctx.socket(zmq.PULL)
            self._pull.set_hwm(hwm)
            self._pull.bind(pull_address)

            self._pub = self._ctx.socket(zmq.PUB)
            self._pub.set_hwm(hwm)
            # For backpressure, block instead of dropping when a Consumer's queue is full.
            self._pub.setsockopt(zmq.XPUB_NODROP, 1)
            self._pub.bind(pub_address)

            # libzmq replies to every control command, so this must be REP.
            self._control = self._ctx.socket(zmq.REP)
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
            "Proxy started: pull=%s pub=%s hwm=%d linger=%.1fs",
            self.pull_address,
            self.pub_address,
            self.hwm,
            self.linger,
        )
        try:
            zmq.proxy_steerable(self._pull, self._pub, None, self._control)
        finally:
            self._shutdown()

    def stop(self):
        """Ask the running Proxy to shut down.

        Returns at once, without waiting for shutdown to finish. Safe to call
        from a signal handler or from another thread.
        """
        # Do not wait for the reply: in a signal handler the proxy cannot run
        # until we return.
        sock = self._ctx.socket(zmq.REQ)
        sock.connect(self._control_address)
        sock.send(b"TERMINATE")
        sock.close()

    def _shutdown(self):
        """Forward what the Producer already sent, then close everything.

        Consumers have until ``linger`` seconds from now to receive it, so a
        stalled Consumer cannot hang shutdown.
        """
        logger.info("Proxy shutting down")
        deadline = time.monotonic() + self.linger

        def remaining_ms():
            return max(0, int((deadline - time.monotonic()) * 1000))

        forwarded = 0
        timed_out = False
        try:
            while remaining_ms() and self._pull.poll(0):
                self._pub.sndtimeo = remaining_ms()
                self._pub.send_multipart(self._pull.recv_multipart())
                forwarded += 1
        except zmq.Again:
            timed_out = True
        if timed_out or self._pull.poll(0):
            logger.warning(
                "Shutdown timed out after %.1fs; discarding messages not yet "
                "forwarded (a Consumer may be stalled)",
                self.linger,
            )
        logger.info("Forwarded %d messages received before shutdown", forwarded)
        self._pull.close(linger=0)
        self._control.close(linger=0)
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
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    proxy = Proxy(args.pull, args.pub, args.hwm, args.linger)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: proxy.stop())
    proxy.start()


if __name__ == "__main__":
    main()
