"""A Producer that sends documents from the RunEngine to the Proxy.

See `bluesky_0mq_proxy2.consumer` for the message format.
"""

import json
import logging
import threading
import time
import uuid

import zmq

from .serialization import safe_json_dump

logger = logging.getLogger("bluesky_0mq_proxy2")


class BlockedError(TimeoutError):
    """The Producer was blocked for longer than its ``block_timeout``."""


class Producer:
    """Send documents to the Proxy, and track which Consumers have received them.

    Subscribe an instance to the RunEngine. Sending blocks when the Proxy's
    queues are full, which applies backpressure to the RunEngine. While it is
    blocked, the RunEngine cannot pause or stop; ``block_timeout`` bounds this.

    Parameters
    ----------
    push_address : str
        Address of the Proxy's PULL socket.
    ack_address : str
        Address to bind for checkpoint confirmations from Consumers.
    consumers : iterable of str
        Names of the Consumers, all of which are required. A Consumer that
        has not confirmed the latest checkpoint is lagging, even if it has
        never connected. (Optional consumers should use Tiled's WebSockets.)
    context : dict, optional
        Added to every document envelope, for example a username or access
        tags. Must not use the keys ``"name"`` or ``"doc"``. Every Consumer
        sees it, so it is no place for a secret.
    checkpoint_interval : float, optional
        Minimum seconds between periodic checkpoints. Checkpoints are sent
        only along with documents, and always after a ``stop`` document.
    hwm : int, optional
        High-water mark of the PUSH socket, in messages.
    warn_after : float, optional
        Log a warning every ``warn_after`` seconds while sending or `flush`
        is blocked. Both still block until they succeed (or time out).
    block_timeout : float, optional
        Seconds a send may block on backpressure before raising
        `BlockedError`. By default, block indefinitely. With the RunEngine's
        default of not ignoring callback exceptions, raising fails the run
        instead of hanging it.

    Examples
    --------
    >>> producer = Producer(
    ...     "ipc:///tmp/in", "ipc:///tmp/ack", ["tiled-writer"], {"username": "dallan"}
    ... )
    >>> RE.subscribe(producer)
    >>> RE(plan())
    >>> producer.flush(timeout=10)  # wait until Consumers have everything
    >>> producer.lags()
    {'tiled-writer': 0.0}
    """

    def __init__(
        self,
        push_address,
        ack_address,
        consumers,
        context=None,
        checkpoint_interval=1.0,
        hwm=1000,
        warn_after=5.0,
        block_timeout=None,
    ):
        if isinstance(consumers, str):
            raise TypeError("consumers must be an iterable of names, not a str")
        self.consumers = frozenset(consumers)
        if not self.consumers:
            raise ValueError("at least one Consumer is required")
        self.context = dict(context or {})
        if {"name", "doc"} & self.context.keys():
            raise ValueError('context must not use the keys "name" or "doc"')
        if block_timeout is not None and block_timeout <= 0:
            raise ValueError("block_timeout must be positive or None")
        self.checkpoint_interval = checkpoint_interval
        self.warn_after = warn_after
        self.block_timeout = block_timeout
        self.uuid = str(uuid.uuid4())

        # The counters and per-Consumer state below are guarded by _condition,
        # which is notified on every confirmation.
        self._condition = threading.Condition()
        self._counter = 0  # Checkpoints sent
        self._documents_sent = 0
        self._sent = {}  # checkpoint counter -> monotonic time sent
        # Consumer name -> last confirmed counter (0: none yet)
        self._confirmed = dict.fromkeys(self.consumers, 0)
        self._warned_unknown = set()
        self._last_checkpoint = time.monotonic()
        # Serializes use of the PUSH socket.
        self._push_lock = threading.Lock()
        self._stopping = threading.Event()

        self._ctx = zmq.Context()
        try:
            self._push = self._ctx.socket(zmq.PUSH)
            self._push.set_hwm(hwm)
            # Each attempt to send is short, so that a blocked send notices
            # close() and block_timeout promptly.
            timeouts = [1.0, warn_after]
            if block_timeout is not None:
                timeouts.append(block_timeout)
            self._push.sndtimeo = int(min(timeouts) * 1000)
            self._push.connect(push_address)
            self._ack = self._ctx.socket(zmq.PULL)
            self._ack.bind(ack_address)
        except BaseException:
            self._ctx.destroy(linger=0)
            raise
        self._thread = threading.Thread(
            target=self._receive_confirmations, name="producer-ack", daemon=True
        )
        self._thread.start()

    def __call__(self, name, doc):
        """Send a document. Blocks while the Proxy's queues are full.

        Raises
        ------
        BlockedError
            If blocked for longer than ``block_timeout``.
        RuntimeError
            If `close` is called while blocked.
        """
        envelope = {"name": name, "doc": doc, **self.context}
        with self._push_lock:
            self._send_locked([b"document", safe_json_dump(envelope)])
            with self._condition:
                self._documents_sent += 1
            # Checkpoint at the end of each run too, so lags() covers its last
            # documents even if they came faster than checkpoint_interval.
            due = time.monotonic() - self._last_checkpoint >= self.checkpoint_interval
            if due or name == "stop":
                self._checkpoint_locked()

    def checkpoint(self):
        """Send a checkpoint and return its counter. Blocks like `__call__`."""
        with self._push_lock:
            return self._checkpoint_locked()

    def flush(self, timeout=None, consumers=None):
        """Block until Consumers have received everything sent so far.

        Parameters
        ----------
        timeout : float, optional
            Seconds to wait for confirmations. By default, wait forever,
            logging a warning every ``warn_after`` seconds. Sending the
            checkpoint can itself block (backpressure) and is not covered.
        consumers : iterable of str, optional
            Names of the Consumers to wait for, a subset of those given to the
            Producer. By default, all of them.

        Raises
        ------
        TimeoutError
            If the Consumers did not all confirm within ``timeout``.
        ValueError
            If ``consumers`` names a Consumer not given to the Producer.
        """
        names = self.consumers if consumers is None else frozenset(consumers)
        if unknown := names - self.consumers:
            raise ValueError(f"Unknown Consumers: {sorted(unknown)}")
        counter = self.checkpoint()
        start = time.monotonic()
        next_warning = self.warn_after
        with self._condition:
            while behind := sorted(n for n in names if self._confirmed[n] < counter):
                elapsed = time.monotonic() - start
                if timeout is not None and elapsed >= timeout:
                    raise TimeoutError(f"Consumers did not confirm in time: {behind}")
                if elapsed >= next_warning:
                    logger.warning(
                        "flush has waited %.0fs for Consumers %s", elapsed, behind
                    )
                    next_warning += self.warn_after
                wake = next_warning if timeout is None else min(next_warning, timeout)
                self._condition.wait(wake - elapsed)

    @property
    def documents_sent(self):
        """Number of documents sent to the Proxy."""
        return self._documents_sent

    @property
    def checkpoints_sent(self):
        """Number of checkpoints sent to the Proxy."""
        return self._counter

    def lags(self):
        """Return approximately how far behind each Consumer is.

        Returns
        -------
        dict
            Consumer name -> seconds since the first checkpoint it has not
            confirmed was sent, or 0.0 if it has confirmed the latest one.
            Documents sent since the latest checkpoint are not counted.
        """
        now = time.monotonic()
        with self._condition:
            result = {}
            for name, confirmed in self._confirmed.items():
                if confirmed >= self._counter:
                    result[name] = 0.0
                else:
                    # Fall back to the oldest kept if that one was pruned.
                    sent = self._sent.get(confirmed + 1, next(iter(self._sent.values())))
                    result[name] = now - sent
            return result

    def close(self, linger=5.0):
        """Stop, allowing ``linger`` seconds to send documents still queued.

        A send blocked by backpressure gives up, raising `RuntimeError` in
        the thread sending, rather than delaying this.
        """
        if self._stopping.is_set():
            return
        self._stopping.set()
        self._thread.join()
        with self._push_lock:
            self._push.close(linger=int(linger * 1000))
        self._ack.close(linger=0)
        self._ctx.term()

    def _checkpoint_locked(self):
        with self._condition:
            self._counter += 1
            counter = self._counter
            self._sent[counter] = time.monotonic()
            # Bound memory if a Consumer never confirms again.
            if len(self._sent) > 10_000:
                del self._sent[next(iter(self._sent))]
            self._last_checkpoint = time.monotonic()
        payload = json.dumps({"uuid": self.uuid, "counter": counter}).encode()
        self._send_locked([b"checkpoint", payload])
        return counter

    def _send_locked(self, frames):
        # Block until sent, as backpressure requires, but say so periodically,
        # and give up on close() or after block_timeout.
        start = time.monotonic()
        next_warning = self.warn_after
        while True:
            if self._stopping.is_set():
                raise RuntimeError("Producer closed while sending")
            try:
                self._push.send_multipart(frames)
                return
            except zmq.Again:
                pass
            elapsed = time.monotonic() - start
            if self.block_timeout is not None and elapsed >= self.block_timeout:
                raise BlockedError(
                    f"Blocked sending to the Proxy for {elapsed:.0f}s; lags={self.lags()}"
                )
            if elapsed >= next_warning:
                logger.warning(
                    "Blocked sending to the Proxy for %.0fs. Is the Proxy running? "
                    "Are all Consumers keeping up? lags=%s",
                    elapsed,
                    self.lags(),
                )
                next_warning += self.warn_after

    def _receive_confirmations(self):
        while not self._stopping.is_set():
            if not self._ack.poll(100):
                continue
            frames = self._ack.recv_multipart()
            try:
                kind, payload, name = frames
                checkpoint = json.loads(payload)
                name = name.decode()
                if kind != b"checkpoint":
                    raise ValueError(f"unknown kind {kind!r}")
            except Exception:
                logger.warning("Ignoring malformed confirmation %r", frames)
                continue
            if checkpoint.get("uuid") != self.uuid:
                continue  # From before this Producer started.
            if name not in self.consumers:
                if name not in self._warned_unknown:
                    self._warned_unknown.add(name)
                    logger.warning("Ignoring confirmations from unknown Consumer %r", name)
                continue
            with self._condition:
                self._confirmed[name] = max(self._confirmed[name], checkpoint["counter"])
                self._condition.notify_all()
