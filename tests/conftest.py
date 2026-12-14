import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace

import pytest
import zmq

from bluesky_0mq_proxy2.producer import Producer
from bluesky_0mq_proxy2.proxy import Proxy


@pytest.fixture
def addrs():
    """IPC addresses: Proxy in (pull), Proxy out (pub), and confirmations (ack).

    Not under pytest's tmp_path: Unix socket paths are limited to about 100
    bytes (macOS), which its nested directories exceed.
    """
    directory = tempfile.mkdtemp(prefix="0mq-")
    yield SimpleNamespace(
        pull=f"ipc://{directory}/pull",
        pub=f"ipc://{directory}/pub",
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

    def start(**kwargs):
        kwargs.setdefault("linger", 1.0)
        proxy = Proxy(addrs.pull, addrs.pub, **kwargs)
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
def spawn():
    """Run `python -m bluesky_0mq_proxy2.<module>`; clean up afterwards."""
    procs = []

    def spawn(module, *args, stdout=subprocess.DEVNULL):
        proc = subprocess.Popen(
            [sys.executable, "-m", f"bluesky_0mq_proxy2.{module}", *args], stdout=stdout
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
        sub = addrs.pub_optional if optional else addrs.pub
        args = ["--sub", sub, "--ack", addrs.ack, "--name", name]
        if optional:
            args.append("--optional")
        with open(path, "a") as stdout:
            return spawn("consumer", *args, stdout=stdout), path

    return spawn_consumer


@pytest.fixture
def make_producer(addrs):
    producers = []

    def make_producer(consumers, **kwargs):
        producer = Producer(addrs.pull, addrs.ack, consumers, **kwargs)
        producers.append(producer)
        return producer

    yield make_producer
    for producer in producers:
        producer.close(linger=0)


@pytest.fixture
def pipeline(start_proxy, spawn_consumer, make_producer):
    """Start a Proxy, Consumers, and a Producer that has heard from them all.

    Returns a namespace with `producer` and `consumers`, a dict of
    name -> (process, output path).
    """

    def pipeline(names, proxy_kwargs=None, **producer_kwargs):
        start_proxy(**(proxy_kwargs or {}))
        consumers = {name: spawn_consumer(name) for name in names}
        producer = make_producer(list(names), **producer_kwargs)
        producer.wait_for_consumers(timeout=10)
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
