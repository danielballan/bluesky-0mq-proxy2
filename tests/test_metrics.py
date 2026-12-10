import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import pytest
from conftest import Runner
from prometheus_client.parser import text_string_to_metric_families

from bluesky_0mq_proxy2.consumer import Consumer
from bluesky_0mq_proxy2.metrics import MetricsServer, format_metrics
from bluesky_0mq_proxy2.producer import BlockedError


def scrape(source):
    """Return ``source``'s metrics as {(name, labels): value}, via a server."""
    server = MetricsServer(source)
    url = f"http://127.0.0.1:{server.port}"
    try:
        with urllib.request.urlopen(f"{url}/metrics") as response:
            assert response.headers["Content-Type"].startswith("text/plain; version=0.0.4")
            text = response.read().decode()
        with pytest.raises(urllib.error.HTTPError, match="404"):
            urllib.request.urlopen(f"{url}/")
    finally:
        server.close()
    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(f"{url}/metrics", timeout=2)
    # The server serves format_metrics (values move on, so compare the keys).
    assert parse(text).keys() == parse(format_metrics(source)).keys()
    return parse(text)


def parse(text):
    return {
        (s.name, tuple(sorted(s.labels.items()))): s.value
        for family in text_string_to_metric_families(text)
        for s in family.samples
    }


P = "bluesky_0mq_proxy2_"


def test_producer_metrics(start_proxy, spawn_consumer, make_producer):
    weird = 'we"ird\\name'  # Exercises label escaping.
    start_proxy(hwm=10)
    spawn_consumer("a")
    weird_consumer, _ = spawn_consumer(weird)
    producer = make_producer(["a", weird], hwm=10, block_timeout=1, checkpoint_interval=0.1)
    producer.wait_for_consumers(timeout=10)
    producer("start", {"uid": "s1"})
    producer("event", {"seq_num": 1})
    producer("event", {"seq_num": 2})
    producer("stop", {"run_start": "s1"})
    producer.flush(timeout=5)
    weird_consumer.send_signal(signal.SIGSTOP)  # Lags from here on.
    time.sleep(0.5)
    with pytest.raises(BlockedError):
        for i in range(10_000):
            producer("event", {"seq_num": i})
    with pytest.raises(TimeoutError):
        producer.flush(timeout=0.5)

    m = scrape(producer)
    a, w = (("consumer", "a"),), (("consumer", weird),)
    assert m[(P + "consumer_lag_seconds", w)] > 0.5
    assert m[(P + "consumer_confirmed_checkpoint", w)] < producer.checkpoints_sent
    # The document that raised, and possibly the checkpoint flush sent.
    assert 1 <= m[(P + "blocked_total", ())] <= 2
    assert 0.9 < m[(P + "blocked_seconds_total", ())] < 5
    assert m[(P + "flush_total", ())] == 2
    assert 0.5 < m[(P + "flush_seconds_total", ())] < 3

    # The document that raised BlockedError was not sent, and is not counted
    # or reported as lost once everything is flowing again.
    weird_consumer.send_signal(signal.SIGCONT)
    producer.flush(timeout=10)
    m = scrape(producer)
    assert m[(P + "consumer_lag_seconds", a)] < 0.5  # Up to date, but for an idle checkpoint.
    assert m[(P + "consumer_lag_seconds", w)] < 0.5
    assert m[(P + "consumer_documents_lost_total", a)] == 0
    assert m[(P + "consumer_documents_lost_total", w)] == 0
    assert m[(P + "consumer_confirmed_checkpoint", a)] >= m[(P + "checkpoints_sent_total", ())] - 1
    assert m[(P + "documents_sent_total", (("document", "start"),))] == 1
    assert m[(P + "documents_sent_total", (("document", "stop"),))] == 1
    assert m[(P + "documents_sent_total", (("document", "event"),))] == producer.documents_sent - 2
    assert m[(P + "bytes_sent_total", ())] == producer.bytes_sent > 0
    assert m[(P + "checkpoints_sent_total", ())] <= producer.checkpoints_sent  # Idle ones go on.
    assert m[(P + "flush_total", ())] == 3
    assert 0 < m[(P + "handshake_seconds", ())] < 10


def test_proxy_and_consumer_metrics(start_proxy, make_producer, addrs):
    proxy, _ = start_proxy(hwm=10)
    release = threading.Event()
    slow = {"start": 0.0, "event": 0.01, "stop": 0.0}

    def callback(envelope):
        release.wait()
        time.sleep(slow[envelope["name"]])

    consumer = Consumer(addrs.pub, addrs.ack, "a", hwm=10)
    thread = threading.Thread(target=consumer.run, args=(callback,), daemon=True)
    thread.start()
    try:
        producer = make_producer(["a"], hwm=10, checkpoint_interval=0.1)
        producer.wait_for_consumers(timeout=10)
        m = scrape(proxy)
        assert m[(P + "proxy_send_blocked_seconds", ())] == 0.0

        def send():
            producer("start", {"uid": "s1"})
            for i in range(n_events):
                producer("event", {"seq_num": i, "data": "x" * 4096})
            producer("stop", {"run_start": "s1"})

        # The Consumer holds its first document, so every queue (and the
        # kernel's socket buffers) fills up and the Proxy blocks sending.
        n_events = 200
        sender = Runner(send)
        time.sleep(1)
        assert sender.is_alive()
        m = scrape(proxy)
        assert m[(P + "proxy_send_blocked_seconds", ())] > 0.5  # Blocked right now.
        release.set()
        sender.join(30)
        assert sender.exception is None
        producer.flush(timeout=10)

        m = scrape(proxy)
        # Documents, plus the checkpoints (idle ones keep coming).
        forwarded = m[(P + "proxy_messages_forwarded_total", ())]
        assert n_events + 2 < forwarded <= n_events + 2 + producer.checkpoints_sent
        assert m[(P + "proxy_bytes_forwarded_total", ())] > producer.bytes_sent
        assert m[(P + "proxy_send_blocked_seconds_total", ())] > 0.5
        assert m[(P + "proxy_send_blocked_seconds", ())] == 0.0

        m = scrape(consumer)
        assert m[(P + "consumer_documents_processed_total", (("document", "event"),))] == n_events
        assert m[(P + "consumer_documents_processed_total", (("document", "stop"),))] == 1
        assert m[(P + "consumer_callback_seconds_count", ())] == n_events + 2
        assert m[(P + "consumer_callback_seconds_sum", ())] > n_events * 0.01
        assert m[(P + "consumer_callback_seconds_bucket", (("le", "0.001"),))] >= 1  # stop
        assert m[(P + "consumer_callback_seconds_bucket", (("le", "0.1"),))] >= n_events + 1
        assert m[(P + "consumer_callback_seconds_bucket", (("le", "+Inf"),))] == n_events + 2
        assert m[(P + "consumer_documents_missed_total", ())] == 0
        assert m[(P + "consumer_checkpoints_confirmed_total", ())] > 0
    finally:
        consumer.stop()
        thread.join(10)


def test_cli_serves_metrics(spawn, spawn_consumer, addrs, make_producer):
    """The Proxy's and the Consumer's command lines take --metrics-port."""
    import socket

    def free_port():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    proxy_port, consumer_port = free_port(), free_port()
    spawn("proxy", "--pull", addrs.pull, "--pub", addrs.pub, "--metrics-port", str(proxy_port))
    spawn(
        "consumer", "--sub", addrs.pub, "--ack", addrs.ack, "--name", "a",
        "--metrics-port", str(consumer_port),
    )
    producer = make_producer(["a"])
    producer.wait_for_consumers(timeout=10)
    producer("start", {"uid": "s1"})
    producer.flush(timeout=10)

    def scrape_port(port):
        deadline = time.monotonic() + 10
        while True:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics") as response:
                    return parse(response.read().decode())
            except urllib.error.URLError:
                assert time.monotonic() < deadline

    m = scrape_port(proxy_port)
    assert m[(P + "proxy_messages_forwarded_total", ())] == 1 + producer.checkpoints_sent
    m = scrape_port(consumer_port)
    assert m[(P + "consumer_documents_processed_total", (("document", "start"),))] == 1


def test_producer_does_not_import_http_server():
    code = "import sys, bluesky_0mq_proxy2.producer; print('http.server' in sys.modules)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.stdout.strip() == "False"
