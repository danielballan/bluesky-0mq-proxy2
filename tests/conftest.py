import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace

import numpy as np
import pytest
import zmq

from bluesky_0mq_proxy2.consumer import Consumer
from bluesky_0mq_proxy2.producer import Producer
from bluesky_0mq_proxy2.proxy import Proxy
from bluesky_0mq_proxy2.wrapper import Wrapper


def run(producer, n_events):
    """Send a run of `n_events` events, with a small array in each."""
    producer("start", {"uid": "s1"})
    for i in range(n_events):
        producer("event", {"seq_num": i + 1, "data": {"x": np.float64(i), "img": np.zeros((2, 2))}})
    producer("stop", {"run_start": "s1"})


@pytest.fixture
def addrs():
    """IPC addresses: Proxy in (pull), Proxy out (router, pub_optional), and
    confirmations (ack).

    Not under pytest's tmp_path: Unix socket paths are limited to about 100
    bytes (macOS), which its nested directories exceed.
    """
    directory = tempfile.mkdtemp(prefix="0mq-")
    yield SimpleNamespace(
        wrap=f"ipc://{directory}/wrap",
        pull=f"ipc://{directory}/pull",
        router=f"ipc://{directory}/router",
        pub_optional=f"ipc://{directory}/pub-optional",
        ack=f"ipc://{directory}/ack",
    )
    shutil.rmtree(directory, ignore_errors=True)


@pytest.fixture
def ctx():
    context = zmq.Context()
    # Sockets garbage-collected unclosed must not wait forever to send.
    context.linger = 0
    yield context
    context.destroy(linger=0)


@pytest.fixture
def start_proxy(addrs):
    """Start a Proxy in a thread. Returns (proxy, thread)."""
    started = []

    def start(required=(), **kwargs):
        kwargs.setdefault("linger", 1.0)
        kwargs.setdefault("ack_address", addrs.ack)  # As the command line does.
        proxy = Proxy(addrs.pull, addrs.router, required, **kwargs)
        thread = threading.Thread(target=proxy.start)
        thread.start()
        started.append((proxy, thread))
        return proxy, thread

    yield start
    for proxy, thread in started:
        if thread.is_alive():
            proxy.stop()
            thread.join(10)


@pytest.fixture
def start_wrapper(addrs):
    """Start a Wrapper (Proxy-bound by default) in a thread. Returns (wrapper, thread)."""
    started = []

    def start(**kwargs):
        kwargs.setdefault("linger", 1.0)
        wrapper = Wrapper(addrs.wrap, addrs.pull, **kwargs)
        thread = threading.Thread(target=wrapper.start)
        thread.start()
        started.append((wrapper, thread))
        return wrapper, thread

    yield start
    for wrapper, thread in started:
        if thread.is_alive():
            wrapper.stop()
            thread.join(10)


@pytest.fixture
def spawn():
    """Run `python -m bluesky_0mq_proxy2.<module>`; clean up afterwards."""
    procs = []

    def spawn(module, *args, stdout=subprocess.DEVNULL, stderr=None):
        proc = subprocess.Popen(
            [sys.executable, "-m", f"bluesky_0mq_proxy2.{module}", *args],
            stdout=stdout,
            stderr=stderr,
        )
        procs.append(proc)
        return proc

    yield spawn
    for proc in procs:
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)  # In case a test stopped it.
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@pytest.fixture
def spawn_consumer(spawn, addrs, tmp_path):
    """Run a demo Consumer printing to a file. Returns (process, output path).

    Output is appended, so a restarted Consumer continues the same file.
    """

    def spawn_consumer(name, optional=False):
        path = tmp_path / f"{name}.out"
        proxy = addrs.pub_optional if optional else addrs.router
        args = ["--proxy", proxy, "--ack", addrs.ack, "--name", name]
        if optional:
            args.append("--optional")
        with open(path, "a") as stdout:
            return spawn("consumer", *args, stdout=stdout), path

    return spawn_consumer


@pytest.fixture
def make_producer(addrs):
    producers = []

    def make_producer(consumers, push_address=None, **kwargs):
        producer = Producer(push_address or addrs.pull, addrs.ack, consumers, **kwargs)
        producers.append(producer)
        return producer

    yield make_producer
    for producer in producers:
        producer.close(linger=0)


@pytest.fixture
def run_consumer(addrs):
    """Run a Consumer in a thread; `callback` is called with each envelope."""
    consumers = []

    def run_consumer(name, callback, hwm=1000):
        consumer = Consumer(addrs.router, addrs.ack, name, hwm=hwm)
        thread = threading.Thread(target=consumer.run, args=(callback,), daemon=True)
        thread.start()
        consumers.append((consumer, thread))
        return consumer

    yield run_consumer
    for consumer, thread in consumers:
        consumer.stop()
        thread.join(10)
        assert not thread.is_alive()


@pytest.fixture
def pipeline(start_proxy, spawn_consumer, make_producer, addrs):
    """Start a Proxy, Consumers, and a Producer that has heard from them all.

    Returns a namespace with `producer` and `consumers`, a dict of
    name -> (process, output path), optional ones included.
    """

    def pipeline(names, optional_consumers=(), proxy_kwargs=None, **producer_kwargs):
        proxy_kwargs = dict(proxy_kwargs or {})
        if optional_consumers:
            proxy_kwargs["pub_optional_address"] = addrs.pub_optional
        start_proxy(required=tuple(names), **proxy_kwargs)
        consumers = {name: spawn_consumer(name) for name in names}
        consumers |= {name: spawn_consumer(name, optional=True) for name in optional_consumers}
        producer = make_producer(list(names), optional_consumers=optional_consumers, **producer_kwargs)
        producer.wait_for_consumers(timeout=10)
        if optional_consumers:
            producer.flush(timeout=10, consumers=optional_consumers)  # Subscribed too.
        return SimpleNamespace(producer=producer, consumers=consumers)

    return pipeline


def caught_up(producer, limit=0.5):
    """Whether every Consumer has confirmed all but the newest checkpoint.

    Idle checkpoints go out every `checkpoint_interval`, so right after a
    flush a Consumer's lag is small, not exactly zero.
    """
    return all(lag < limit for lag in producer.lags().values())


class Runner(threading.Thread):
    """Run `target` in a thread, keeping the exception it raises, if any."""

    def __init__(self, target, *args):
        super().__init__(target=self._run, args=(target, *args), daemon=True)
        self.exception = None
        self.start()

    def _run(self, target, *args):
        try:
            target(*args)
        except BaseException as exc:
            self.exception = exc
