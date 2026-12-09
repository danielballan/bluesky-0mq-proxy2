"""A Consumer that receives documents from the Proxy and confirms checkpoints.

Messages from the Producer, via the Proxy, have two frames, a kind and a JSON
payload:

- ``[b"document", {"name": ..., "doc": ..., <context>}]``
- ``[b"checkpoint", {"uuid": ..., "counter": ...}]``

The Consumer confirms a checkpoint by sending the payload back to the Producer
unchanged, with its name: ``[b"checkpoint", <payload>, <name>]``.
"""

import argparse
import json
import logging
import signal

import zmq

logger = logging.getLogger("bluesky_0mq_proxy2")


class Consumer:
    """Receive documents from the Proxy and confirm checkpoints to the Producer.

    Parameters
    ----------
    sub_address : str
        Address of the Proxy's PUB socket.
    ack_address : str
        Address of the Producer's PULL socket, for checkpoint confirmations.
    name : str
        Name sent with each confirmation, so the Producer can tell Consumers
        apart.
    hwm : int, optional
        High-water mark of the SUB socket, in messages.

    Examples
    --------
    >>> consumer = Consumer("ipc:///tmp/out", "ipc:///tmp/ack", "printer")
    >>> consumer.run(lambda envelope: print(envelope["name"]))  # blocks
    """

    def __init__(self, sub_address, ack_address, name, hwm=1000):
        self.sub_address = sub_address
        self.ack_address = ack_address
        self.name = name
        self._ctx = zmq.Context()
        self._sub = self._ctx.socket(zmq.SUB)
        self._sub.set_hwm(hwm)
        self._sub.subscribe(b"")
        self._sub.connect(sub_address)
        self._ack = self._ctx.socket(zmq.PUSH)
        self._ack.connect(ack_address)

    def run(self, callback):
        """Pass each document envelope to ``callback`` until interrupted.

        Parameters
        ----------
        callback : callable
            Called with each envelope, a dict with keys ``"name"``, ``"doc"``
            and any context from the Producer.
        """
        logger.info(
            "Consumer %r started: sub=%s ack=%s",
            self.name,
            self.sub_address,
            self.ack_address,
        )
        try:
            while True:
                kind, payload = self._sub.recv_multipart()
                if kind == b"document":
                    callback(json.loads(payload))
                elif kind == b"checkpoint":
                    self._confirm(payload)
                else:
                    logger.warning("Ignoring message of unknown kind %r", kind)
        except KeyboardInterrupt:
            pass
        finally:
            self._ctx.destroy(linger=0)
            logger.info("Consumer %r stopped", self.name)

    def _confirm(self, payload):
        # Never block: a Consumer stuck here would stall the Proxy (NODROP)
        # and so the Producer. A dropped confirmation only shows up as lag.
        try:
            self._ack.send_multipart(
                [b"checkpoint", payload, self.name.encode()], flags=zmq.NOBLOCK
            )
        except zmq.Again:
            logger.warning("Could not confirm checkpoint %s to Producer", payload)


def print_envelope(envelope):
    """Print a document envelope as one line: its name, then the document."""
    print(f"{envelope['name']}: {json.dumps(envelope['doc'])}", flush=True)


def main():
    """Run a Consumer that prints documents to stdout until SIGINT or SIGTERM."""
    parser = argparse.ArgumentParser(
        prog="bluesky-0mq-proxy2-consumer",
        description="Print documents received from the Proxy to stdout.",
        epilog="Every Consumer is required. If this one stops reading, the "
        "Proxy and then the RunEngine block. That includes stdout blocking: do "
        "not pipe it into a pager such as less, or into anything that may "
        "stop reading. Redirect it to a file instead.",
    )
    parser.add_argument(
        "--sub",
        default="ipc:///tmp/bluesky-0mq-proxy2-out",
        help="address of the Proxy's PUB socket (default: %(default)s)",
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
        help="high-water mark of the SUB socket, in messages (default: %(default)s)",
    )
    args = parser.parse_args()
    # Logs go to stderr, documents to stdout.
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    Consumer(args.sub, args.ack, args.name, args.hwm).run(print_envelope)


if __name__ == "__main__":
    main()
