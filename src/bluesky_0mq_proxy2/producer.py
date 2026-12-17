"""A Producer that sends documents from the RunEngine to the Proxy.

See `bluesky_0mq_proxy2.consumer` for the message format.
"""

import json
import logging
import math
import threading
import time
import uuid

import zmq
from opentelemetry import propagate, trace

from .metrics import Metric
from .serialization import safe_json_dump

logger = logging.getLogger("bluesky_0mq_proxy2")
tracer = trace.get_tracer("bluesky_0mq_proxy2")

# Bound on the checkpoints remembered while a Consumer is not confirming. Only
# those still queued for a slow Consumer are needed, far fewer than this.
MAX_CHECKPOINTS_KEPT = 10_000
# Seconds between checkpoints sent while waiting for Consumers to connect or
# catch up.
WAIT_INTERVAL = 0.2
# Seconds each attempt to send may block, so that a blocked send notices
# close() promptly.
MAX_SEND_WAIT = 1.0
# Seconds for which the Proxy's last status report is taken to still hold.
# The Proxy reports every second.
PROXY_STATUS_MAX_AGE = 5.0


class BlockedError(TimeoutError):
    """The Producer was blocked for longer than its `block_timeout`."""


class DataLossError(RuntimeError):
    """A Consumer missed documents, which are not replayed.

    Attributes
    ----------
    losses : dict
        Consumer name -> documents it may have missed since `Producer.flush`
        last reported on it.
    """

    def __init__(self, losses):
        self.losses = losses
        details = ", ".join(f"{name!r} up to {n}" for name, n in sorted(losses.items()))
        super().__init__(
            f"Consumers may have missed documents since the previous flush: {details}"
        )


class Producer:
    """Send documents to the Proxy, and track which Consumers have received them.

    Subscribe an instance to the RunEngine. Sending blocks when the Proxy's
    queues are full, which applies backpressure to the RunEngine. While it is
    blocked, the RunEngine cannot pause or stop; `block_timeout` bounds this.

    Every Consumer in `consumers` is required. Documents are not sent until
    each one has confirmed a checkpoint (see `wait_for_consumers`), and a
    Consumer that restarts, or otherwise misses documents, is reported by
    `flush` and `losses`, since the documents are not replayed.

    Consumers in `optional_consumers` never hold up the RunEngine: they
    subscribe to the Proxy's PUB socket, which drops what a full queue
    cannot take; the first document does not wait for them; and `flush` does
    not wait for them or raise for what they missed, unless asked to by name.
    Their lags and losses are still tracked, logged (at INFO) and served as
    metrics.

    Tracing (OpenTelemetry): each document carries the context of the span
    active when it was sent, so the Consumer's work on it joins that trace.
    `flush`, waiting for Consumers to connect or (`max_lag`) catch up, and
    any time a send is blocked by backpressure are spans, named
    `bluesky_0mq_proxy2.flush`, `bluesky_0mq_proxy2.wait_for_consumers`,
    `bluesky_0mq_proxy2.catch_up` and `bluesky_0mq_proxy2.blocked`. Nothing
    is exported unless the application configures a tracer provider.

    Parameters
    ----------
    push_address : str
        Address of the Wrapper's PULL socket.
    ack_address : str
        Address to bind for checkpoint confirmations from Consumers. The
        Consumers and the Proxy also report there that they are running and
        whom the Proxy requires and is waiting for; the Producer warns when
        the Proxy's required Consumers differ from its own or two Consumers
        share a name, and says what the Proxy is waiting for when it waits.
    consumers : iterable of str
        Names of the required Consumers. A Consumer that has not confirmed
        the latest checkpoint is lagging, even if it has never connected.
    optional_consumers : iterable of str, optional
        Names of the optional Consumers (see above). By default, none.
    context : dict, optional
        Sent in every document envelope, under `"context"`, for example a
        username or access tags. Every Consumer sees it, so it is no place
        for a secret.
    checkpoint_interval : float, optional
        Seconds between periodic checkpoints, sent along with documents and
        also while idle, so that `lags` stays current between runs. A
        checkpoint is always sent after a `stop` document.
    hwm : int, optional
        High-water mark of the PUSH socket, in messages.
    warn_after : float, optional
        Log a warning every `warn_after` seconds while sending or `flush`
        is blocked. Both still block until they succeed (or time out).
    block_timeout : float, optional
        Seconds a send may block, on backpressure or waiting for Consumers,
        before raising `BlockedError`. By default, block indefinitely. With
        the RunEngine's default of not ignoring callback exceptions, raising
        fails the run instead of hanging it.
    max_lag : float, optional
        Seconds a required Consumer may lag (see `lags`) before sending
        blocks until it catches up, as under backpressure and subject to
        `block_timeout`. Without it, a Consumer that dies or stalls holds
        up sending only once the queues between them fill. By default,
        no limit.

    Examples
    --------
    >>> producer = Producer(
    ...     "ipc:///tmp/in", "ipc:///tmp/ack", ["tiled-writer"], {"username": "dallan"}
    ... )
    >>> RE.subscribe(producer)
    >>> RE(plan())
    >>> producer.flush(timeout=10)  # wait until Consumers have everything
    >>> producer.lags()  # small: an idle checkpoint may be in flight
    {'tiled-writer': 0.0}
    >>> producer.losses()
    {'tiled-writer': 0}
    """

    def __init__(
        self,
        push_address,
        ack_address,
        consumers,
        optional_consumers=(),
        context=None,
        checkpoint_interval=1.0,
        hwm=1000,
        warn_after=5.0,
        block_timeout=None,
        max_lag=None,
    ):
        if isinstance(consumers, str) or isinstance(optional_consumers, str):
            raise TypeError("consumers must be an iterable of names, not a str")
        self.required = frozenset(consumers)
        self.optional = frozenset(optional_consumers)
        if both := self.required & self.optional:
            raise ValueError(f"Consumers both required and optional: {sorted(both)}")
        self.consumers = self.required | self.optional
        if not self.consumers:
            raise ValueError("at least one Consumer is required")
        self.context = dict(context or {})
        for option, value in [("block_timeout", block_timeout), ("max_lag", max_lag)]:
            if value is not None and value <= 0:
                raise ValueError(f"{option} must be positive or None")
        self.checkpoint_interval = checkpoint_interval
        self.warn_after = warn_after
        self.block_timeout = block_timeout
        self.max_lag = max_lag
        self.uuid = str(uuid.uuid4())

        # The counters and per-Consumer state below are guarded by _condition,
        # which is notified on every confirmation.
        self._condition = threading.Condition()
        self._counter = 0  # Checkpoints sent
        self._seq = 0  # Documents sent
        self._documents_by_name = {}  # Document name -> number sent
        self._bytes_sent = 0
        self._blocked_total = 0  # Sends blocked by backpressure, and for how long
        self._blocked_seconds = 0.0
        self._flush_total = 0
        self._flush_seconds = 0.0
        self._handshake_seconds = 0.0  # Time the first document waited for Consumers
        self._sent = {}  # Checkpoint counter -> (monotonic time sent, seq)
        # Consumer name -> last confirmed counter (0: none yet), and seq then
        self._confirmed = dict.fromkeys(self.consumers, 0)
        self._confirmed_seq = dict.fromkeys(self.consumers, 0)
        # Consumer name -> monotonic time the first checkpoint it has not
        # confirmed was sent (None: up to date)
        self._behind_since = dict.fromkeys(self.consumers)
        # Consumer name -> instance id of the process confirming (None: none yet)
        self._instance = dict.fromkeys(self.consumers)
        # Instance id, of every Consumer process seen -> `lost` it last reported
        self._instance_lost = {}
        # Consumer name -> documents it may have missed: in total, and since
        # flush() last reported on it
        self._lost = dict.fromkeys(self.consumers, 0)
        self._lost_unreported = dict.fromkeys(self.consumers, 0)
        self._connected = False  # Every Consumer has confirmed a checkpoint
        self._warned_unknown = set()
        self._warned_duplicate = set()
        self._warned_role = set()
        # From hellos. Consumer name -> the instance that appeared last, and
        # those that appeared before it.
        self._hello_newest = {}
        self._hello_older = {}
        # The Proxy's last status report: (monotonic time received, its
        # required Consumers, Consumer name -> why it is waiting for it).
        self._proxy_status = None
        self._warned_proxy_required = set()
        self._last_checkpoint = time.monotonic()
        # Serializes use of the PUSH socket, which also keeps seq in step with
        # the order messages are sent in.
        self._push_lock = threading.Lock()
        self._stopping = threading.Event()

        self._ctx = zmq.Context()
        try:
            self._push = self._ctx.socket(zmq.PUSH)
            self._push.set_hwm(hwm)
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
        """Send a document.

        Blocks while the Proxy's queues are full, before the first document
        until every required Consumer has confirmed a checkpoint, and while
        one lags by more than `max_lag`.

        Raises
        ------
        BlockedError
            If blocked for longer than `block_timeout`.
        RuntimeError
            If `close` is called while blocked.
        """
        envelope = {"name": name, "doc": doc, "context": self.context}
        payload = safe_json_dump(envelope)
        with self._push_lock:
            self._wait_for_consumers_locked(self.block_timeout)
            if self.max_lag is not None:
                self._wait_locked(
                    "catch_up", "to catch up", self._too_far_behind_locked, self.block_timeout
                )
            with self._condition:
                self._seq += 1
                seq = self._seq
            try:
                self._send_locked([b"document", self._header(seq), payload])
            except BaseException:
                # Not sent, so not counted: seq is the number of documents sent.
                with self._condition:
                    self._seq -= 1
                raise
            with self._condition:
                self._documents_by_name[name] = self._documents_by_name.get(name, 0) + 1
                self._bytes_sent += len(payload)
            # Checkpoint at the end of each run too, so lags() covers its last
            # documents even if they came faster than checkpoint_interval.
            due = time.monotonic() - self._last_checkpoint >= self.checkpoint_interval
            if due or name == "stop":
                self._checkpoint_locked()

    def wait_for_consumers(self, timeout=None):
        """Block until every required Consumer has confirmed a checkpoint.

        The first document waits for this anyway: not for delivery (the
        Proxy holds documents for a required Consumer that has not connected
        yet) but to catch a missing or misnamed Consumer before data flows.
        Calling it beforehand fails early (or not at all) rather than
        blocking the RunEngine. Optional Consumers are not waited for;
        `flush` with their names does that.

        Parameters
        ----------
        timeout : float, optional
            Seconds to wait. By default, wait forever, logging a warning
            every `warn_after` seconds.

        Raises
        ------
        BlockedError
            If the Consumers did not all confirm within `timeout`.
        """
        with self._push_lock:
            self._wait_for_consumers_locked(timeout)

    def checkpoint(self):
        """Send a checkpoint and return its counter. Blocks like `__call__`."""
        with self._push_lock:
            return self._checkpoint_locked()

    def flush(self, timeout=None, consumers=None):
        """Block until Consumers have received everything sent so far.

        Parameters
        ----------
        timeout : float, optional
            Seconds to wait, for sending the checkpoint (which backpressure
            can block) and for the confirmations together. By default, wait
            forever, logging a warning every `warn_after` seconds.
        consumers : iterable of str, optional
            Names of the Consumers to wait for, a subset of those given to the
            Producer. By default, the required ones.

        Raises
        ------
        TimeoutError
            If the Consumers did not all confirm within `timeout`. It is a
            `BlockedError` if the checkpoint could not even be sent in that
            time, or within `block_timeout`.
        RuntimeError
            If `close` is called while waiting.
        DataLossError
            If any of the Consumers waited for may have missed documents
            since this method last reported on it. They have received
            everything sent since, and the next call succeeds; the missed
            documents are gone. Optional Consumers are waited for, and
            raised for, only when named in `consumers`.
        ValueError
            If `consumers` names a Consumer not given to the Producer.
        """
        names = self.required if consumers is None else frozenset(consumers)
        if unknown := names - self.consumers:
            raise ValueError(f"Unknown Consumers: {sorted(unknown)}")
        attributes = {"bluesky_0mq_proxy2.consumers": sorted(names)}
        start = time.monotonic()
        try:
            with tracer.start_as_current_span("bluesky_0mq_proxy2.flush", attributes=attributes):
                self._flush(names, timeout, start)
        finally:
            with self._condition:
                self._flush_total += 1
                self._flush_seconds += time.monotonic() - start

    def _flush(self, names, timeout, start):
        # The timeout covers taking the lock (another thread's send may be
        # blocked while holding it) and sending the checkpoint too.
        if not self._push_lock.acquire(timeout=-1 if timeout is None else timeout):
            raise BlockedError(f"flush waited {timeout:.0f}s for another send, which is blocked")
        try:
            limit = None if timeout is None else max(timeout - (time.monotonic() - start), 0)
            counter = self._checkpoint_locked(limit=limit)
        finally:
            self._push_lock.release()
        next_warning = self.warn_after
        with self._condition:
            while behind := sorted(n for n in names if self._confirmed[n] < counter):
                if self._stopping.is_set():
                    raise RuntimeError("Producer closed while flushing")
                elapsed = time.monotonic() - start
                if timeout is not None and elapsed >= timeout:
                    raise TimeoutError(
                        f"Consumers did not confirm in time: {behind}{self._proxy_hint(behind)}"
                    )
                if elapsed >= next_warning:
                    logger.warning(
                        "flush has waited %.0fs for Consumers %s%s",
                        elapsed,
                        behind,
                        self._proxy_hint(behind),
                    )
                    next_warning += self.warn_after
                wake = next_warning if timeout is None else min(next_warning, timeout)
                self._condition.wait(wake - elapsed)
            losses = {n: self._lost_unreported[n] for n in names if self._lost_unreported[n]}
            for name in losses:
                self._lost_unreported[name] = 0
        if losses:
            raise DataLossError(losses)

    @property
    def documents_sent(self):
        """Number of documents sent to the Proxy."""
        return self._seq

    @property
    def bytes_sent(self):
        """Bytes of serialized documents sent to the Proxy."""
        return self._bytes_sent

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
        with self._condition:
            return self._lags_locked()

    def _lags_locked(self):
        now = time.monotonic()
        return {
            name: 0.0 if since is None else now - since
            for name, since in self._behind_since.items()
        }

    def losses(self):
        """Return how many documents each Consumer may have missed, in total.

        Returns
        -------
        dict
            Consumer name -> documents sent while it was not receiving (an
            upper bound, since a Consumer that restarts may have received
            some documents after the checkpoint it last confirmed) plus
            documents it reported missing or failing to process, in all
            since the Producer started.
        """
        with self._condition:
            return dict(self._lost)

    def metrics(self):
        """Return this Producer's metrics, a list of `bluesky_0mq_proxy2.metrics.Metric`."""

        def per_consumer(values):
            return [("", {"consumer": name}, value) for name, value in sorted(values.items())]

        def single(value):
            return [("", {}, value)]

        with self._condition:
            return [
                Metric(
                    "consumer_lag_seconds",
                    "gauge",
                    "Seconds since the first checkpoint the Consumer has not "
                    "confirmed was sent; 0 if up to date.",
                    per_consumer(self._lags_locked()),
                ),
                Metric(
                    "consumer_documents_lost_total",
                    "counter",
                    "Documents the Consumer may have missed, which are not replayed.",
                    per_consumer(self._lost),
                ),
                Metric(
                    "consumer_confirmed_checkpoint",
                    "gauge",
                    "Counter of the last checkpoint the Consumer confirmed.",
                    per_consumer(self._confirmed),
                ),
                Metric(
                    "documents_sent_total",
                    "counter",
                    "Documents sent to the Proxy, by document name.",
                    [
                        ("", {"document": name}, count)
                        for name, count in sorted(self._documents_by_name.items())
                    ],
                ),
                Metric(
                    "bytes_sent_total",
                    "counter",
                    "Bytes of serialized documents sent to the Proxy.",
                    single(self._bytes_sent),
                ),
                Metric(
                    "checkpoints_sent_total",
                    "counter",
                    "Checkpoints sent to the Proxy.",
                    single(self._counter),
                ),
                Metric(
                    "blocked_total",
                    "counter",
                    "Sends blocked by backpressure.",
                    single(self._blocked_total),
                ),
                Metric(
                    "blocked_seconds_total",
                    "counter",
                    "Seconds sends were blocked by backpressure, during which "
                    "the RunEngine could not proceed.",
                    single(self._blocked_seconds),
                ),
                Metric("flush_total", "counter", "Calls to flush.", single(self._flush_total)),
                Metric(
                    "flush_seconds_total",
                    "counter",
                    "Seconds spent in flush.",
                    single(self._flush_seconds),
                ),
                Metric(
                    "handshake_seconds",
                    "gauge",
                    "Seconds the first document waited for every Consumer to "
                    "confirm a checkpoint; 0 until they all have.",
                    single(self._handshake_seconds),
                ),
            ]

    def close(self, linger=5.0):
        """Stop, allowing `linger` seconds to send documents still queued.

        A send blocked by backpressure, or a `flush` waiting, gives up,
        raising `RuntimeError` in its thread, rather than delaying this.
        """
        if self._stopping.is_set():
            return
        self._stopping.set()
        with self._condition:
            self._condition.notify_all()  # Wake flush().
        self._thread.join()
        with self._push_lock:
            self._push.close(linger=int(linger * 1000))
        self._ack.close(linger=0)
        self._ctx.term()

    def _header(self, seq):
        header = {"uuid": self.uuid, "seq": seq}
        propagate.inject(header)  # traceparent, if a span is active
        return json.dumps(header).encode()

    def _wait_for_consumers_locked(self, timeout):
        if self._connected:
            return
        seconds = self._wait_locked(
            "wait_for_consumers",
            "to connect",
            lambda: sorted(n for n in self.required if not self._confirmed[n]),
            timeout,
        )
        with self._condition:
            self._connected = True
            self._handshake_seconds = seconds

    def _too_far_behind_locked(self):
        lags = self._lags_locked()
        return sorted(n for n in self.required if lags[n] > self.max_lag)

    def _wait_locked(self, span_name, description, behind, timeout):
        """Send checkpoints until `behind()` returns no Consumer names.

        `behind` is called with `_condition` held. Returns the seconds waited.
        """
        with self._condition:
            names = behind()
        if not names:
            return 0.0
        with tracer.start_as_current_span(f"bluesky_0mq_proxy2.{span_name}") as span:
            start = time.monotonic()
            next_warning = self.warn_after
            while names:
                span.set_attribute("bluesky_0mq_proxy2.consumers_behind", names)
                elapsed = time.monotonic() - start
                if timeout is not None and elapsed >= timeout:
                    raise BlockedError(
                        f"Waited {elapsed:.0f}s for Consumers {description}: {names}"
                        f"{self._proxy_hint(names)}"
                    )
                if elapsed >= next_warning:
                    logger.warning(
                        "Waited %.0fs for Consumers %s: %s%s",
                        elapsed,
                        description,
                        names,
                        self._proxy_hint(names),
                    )
                    next_warning += self.warn_after
                # An optional Consumer receives only checkpoints sent after
                # it subscribed, and one that restarted needs a fresh one to
                # confirm, so keep sending them.
                try:
                    self._checkpoint_locked(
                        limit=None if timeout is None else timeout - elapsed
                    )
                except BlockedError:
                    if timeout is None or time.monotonic() - start < timeout:
                        raise  # `block_timeout` ran out, not this wait.
                    continue  # Raise as this wait timing out, above.
                with self._condition:
                    self._condition.wait_for(lambda: not behind(), WAIT_INTERVAL)
                    names = behind()
            return time.monotonic() - start

    def _checkpoint_locked(self, block=True, limit=None):
        with self._condition:
            self._counter += 1
            counter = self._counter
            seq = self._seq
            sent_at = self._last_checkpoint = time.monotonic()
            self._sent[counter] = (sent_at, seq)
            self._prune_sent_locked()
        payload = json.dumps({"counter": counter}).encode()
        frames = [b"checkpoint", self._header(seq), payload]
        try:
            if block:
                self._send_locked(frames, limit)
            else:
                self._push.send_multipart(frames, flags=zmq.NOBLOCK)
        except BaseException as exc:
            # Not sent, so not counted. Nothing else has taken a counter
            # since: that needs the push lock, which this thread holds.
            with self._condition:
                del self._sent[counter]
                self._counter -= 1
                # Whoever confirmed the one before is up to date after all.
                for name in self.consumers:
                    if self._confirmed[name] >= self._counter:
                        self._behind_since[name] = None
            if block or not isinstance(exc, zmq.Again):
                raise
            # The queue is full, so the Producer is hardly idle.
            return counter
        with self._condition:
            for name, since in self._behind_since.items():
                if since is None and self._confirmed[name] < counter:
                    self._behind_since[name] = sent_at
        return counter

    def _prune_sent_locked(self):
        # Keep the checkpoints from the oldest one that a Consumer last
        # confirmed: when it confirms the next ones, lags() needs their send
        # times and loss accounting their seq. A Consumer that has never
        # confirmed needs none of them.
        floor = min((c for c in self._confirmed.values() if c), default=0)
        while self._sent:
            oldest = next(iter(self._sent))
            if oldest >= floor and len(self._sent) <= MAX_CHECKPOINTS_KEPT:
                break
            del self._sent[oldest]

    def _sent_locked(self, counter):
        """Return (time sent, seq) of checkpoint `counter`.

        If it was pruned, fall back to the oldest kept, which was sent later:
        this underestimates lag and loss.
        """
        return self._sent.get(counter) or next(iter(self._sent.values()))

    def _send_locked(self, frames, limit=None):
        """Send, blocking for at most `block_timeout` and `limit` seconds (None: no limit)."""
        if self._stopping.is_set():
            raise RuntimeError("Producer closed while sending")
        try:
            self._push.send_multipart(frames, flags=zmq.NOBLOCK)
        except zmq.Again:
            pass
        else:
            return
        # Blocked. Keep trying, as backpressure requires, but say so
        # periodically, and give up on close() or after the timeout. A span
        # covers the time blocked.
        timeout = min((t for t in (self.block_timeout, limit) if t is not None), default=None)
        start = time.monotonic()
        try:
            with tracer.start_as_current_span("bluesky_0mq_proxy2.blocked") as span:
                self._retry_send(frames, span, start, timeout)
        finally:
            with self._condition:
                self._blocked_total += 1
                self._blocked_seconds += time.monotonic() - start

    def _retry_send(self, frames, span, start, timeout):
        next_warning = self.warn_after
        while True:
            elapsed = time.monotonic() - start
            # Only a required Consumer can be the cause of backpressure.
            lags = {n: l for n, l in self.lags().items() if n in self.required}
            span.set_attribute(
                "bluesky_0mq_proxy2.consumers_behind", sorted(n for n, l in lags.items() if l)
            )
            if self._stopping.is_set():
                raise RuntimeError("Producer closed while sending")
            if timeout is not None and elapsed >= timeout:
                raise BlockedError(
                    f"Blocked sending to the Proxy for {elapsed:.0f}s; lags={lags}"
                    f"{self._proxy_hint()}"
                )
            if elapsed >= next_warning:
                logger.warning(
                    "Blocked sending to the Proxy for %.0fs. Are the Wrapper and "
                    "the Proxy running? "
                    "Are all Consumers keeping up? lags=%s%s",
                    elapsed,
                    lags,
                    self._proxy_hint(),
                )
                next_warning += self.warn_after
            wait = min(MAX_SEND_WAIT, next_warning - elapsed)
            if timeout is not None:
                wait = min(wait, timeout - elapsed)
            self._push.sndtimeo = math.ceil(wait * 1000)
            try:
                self._push.send_multipart(frames)
                return
            except zmq.Again:
                pass

    def _receive_confirmations(self):
        while not self._stopping.is_set():
            try:
                if self._ack.poll(100):
                    self._handle_confirmation(self._ack.recv_multipart())
                self._maybe_checkpoint_idle()
            except Exception:
                # Carry on: without this thread, flush() and lags() stall.
                logger.exception("Error handling confirmations")

    def _maybe_checkpoint_idle(self):
        # Keep lags() current while no documents are flowing. A send in
        # progress has the lock and checkpoints by itself.
        if time.monotonic() - self._last_checkpoint < self.checkpoint_interval:
            return
        if not self._push_lock.acquire(blocking=False):
            return
        try:
            self._checkpoint_locked(block=False)
        finally:
            self._push_lock.release()

    def _handle_confirmation(self, frames):
        """Handle a message from a Consumer (confirmation or hello) or the Proxy (status)."""
        try:
            kind, payload = frames
            message = json.loads(payload)
            if kind == b"proxy":
                required = frozenset(message["required"])
                waiting = dict(message["waiting"])
                if not all(isinstance(n, str) for n in [*required, *waiting, *waiting.values()]):
                    raise ValueError("names and reasons must be strings")
            elif kind in (b"checkpoint", b"hello"):
                name = message["consumer"]
                instance = message["instance"]
                if kind == b"checkpoint":
                    counter = int(message["counter"])
                    before = int(message["before"])
                    lost = int(message["lost"])
            else:
                raise ValueError(f"unknown kind {kind!r}")
        except (ValueError, KeyError, TypeError):
            logger.warning("Ignoring malformed confirmation %r", frames)
            return
        if kind == b"proxy":
            self._record_proxy_status(required, waiting)
            return
        if kind == b"checkpoint" and message.get("uuid") != self.uuid:
            return  # From before this Producer started.
        if name not in self.consumers:
            if name not in self._warned_unknown:
                self._warned_unknown.add(name)
                logger.warning(
                    "Ignoring unknown Consumer %r, which is not among this Producer's Consumers",
                    name,
                )
            return
        optional = name in self.optional
        if bool(message.get("optional")) != optional and name not in self._warned_role:
            self._warned_role.add(name)
            logger.warning(
                "Consumer %r is %s here but was not started as such. An optional "
                "Consumer connected as required can hold up the RunEngine; a "
                "required one connected as optional can miss documents.",
                name,
                "optional" if optional else "required",
            )
        with self._condition:
            if kind == b"hello":
                self._record_hello_locked(name, instance)
                return
            if counter > self._counter:
                logger.warning("Ignoring confirmation of unsent checkpoint %d", counter)
                return
            self._record_locked(name, instance, counter, before, lost)
            self._condition.notify_all()

    def _record_hello_locked(self, name, instance):
        """Notice two Consumer processes running under one name.

        A required Consumer displaced by a newer one with its name receives
        nothing, so confirms nothing; it still says hello.
        """
        newest = self._hello_newest.get(name)
        if instance == newest:
            return
        older = self._hello_older.setdefault(name, set())
        if instance not in older:
            # A process not heard from before: a restart, as far as this shows.
            if newest is not None:
                older.add(newest)
            self._hello_newest[name] = instance
        elif name not in self._warned_duplicate:
            # One that appeared before the newest is still running.
            self._warned_duplicate.add(name)
            logger.warning(
                "Two Consumers are running with the name %r (instances %s and %s). "
                "Each needs its own name: a required Consumer is displaced by a "
                "newer one with its name, and receives nothing more.",
                name,
                instance,
                newest,
            )

    def _record_proxy_status(self, required, waiting):
        with self._condition:
            self._proxy_status = (time.monotonic(), required, waiting)
        if required == self.required or required in self._warned_proxy_required:
            return
        self._warned_proxy_required.add(required)
        problems = []
        if missing := sorted(self.required - required):
            problems.append(
                f"{missing} are required here but not by the Proxy, which sends them nothing"
            )
        if extra := sorted(required - self.required):
            problems.append(
                f"{extra} are required by the Proxy but not here, and hold up every "
                "Consumer when absent or behind"
            )
        logger.warning(
            "The Proxy and this Producer disagree on the required Consumers: %s.",
            "; ".join(problems),
        )

    def _proxy_hint(self, behind=()):
        """What the Proxy last reported that bears on a wait, to append to a message.

        Empty if the Proxy has not reported lately or has nothing to add.
        """
        with self._condition:
            status = self._proxy_status
        if status is None or time.monotonic() - status[0] > PROXY_STATUS_MAX_AGE:
            return ""
        _, required, waiting = status
        clauses = []
        if waiting:
            reasons = ", ".join(f"{name!r} ({why})" for name, why in sorted(waiting.items()))
            clauses.append(f"the Proxy is waiting for {reasons}")
        if unsent := sorted(n for n in behind if n in self.required and n not in required):
            clauses.append(
                f"the Proxy sends nothing to {unsent}, not among its required Consumers"
            )
        return "".join(f"; {clause}" for clause in clauses)

    def _record_locked(self, name, instance, counter, before, lost):
        if instance not in self._instance_lost:
            # A new Consumer process. Documents sent after the checkpoint the
            # previous one last confirmed, and before this one received
            # anything, may have reached neither.
            self._instance_lost[instance] = 0
            missed = before - self._confirmed_seq[name]
            if missed > 0:
                what = "connected late" if self._instance[name] is None else "restarted"
                self._record_loss_locked(
                    name, missed, f"Consumer {name!r} {what} and may have missed {missed} documents"
                )
        elif instance != self._instance[name] and name not in self._warned_duplicate:
            self._warned_duplicate.add(name)
            logger.warning(
                "Confirmations for Consumer %r alternate between two "
                "instances. Are two Consumers using that name?",
                name,
            )
        self._instance[name] = instance
        reported = lost - self._instance_lost[instance]
        if reported > 0:
            self._instance_lost[instance] = lost
            self._record_loss_locked(
                name, reported, f"Consumer {name!r} reports {reported} documents missed or failed"
            )
        if counter > self._confirmed[name]:
            self._confirmed[name] = counter
            self._confirmed_seq[name] = self._sent_locked(counter)[1]
            if counter >= self._counter:
                self._behind_since[name] = None
            else:
                self._behind_since[name] = self._sent_locked(counter + 1)[0]

    def _record_loss_locked(self, name, count, description):
        self._lost[name] += count
        self._lost_unreported[name] += count
        # Expected of an optional Consumer; a fault for a required one.
        level = logging.INFO if name in self.optional else logging.ERROR
        logger.log(level, "%s. They are not replayed. losses=%s", description, dict(self._lost))
