"""Optional Consumers: they may miss documents, but never hold up the RunEngine."""

import signal
import time

import pytest
from conftest import Runner

from bluesky_0mq_proxy2.producer import DataLossError, Producer


def run(producer, n_events):
    producer("start", {"uid": "s1"})
    for i in range(n_events):
        producer("event", {"seq_num": i + 1, "data": "x" * 1000})
    producer("stop", {"run_start": "s1"})


def test_a_name_cannot_be_both(addrs):
    with pytest.raises(ValueError, match="both"):
        Producer(addrs.pull, addrs.ack, ["a"], optional_consumers=["a"])


def test_absent_optional_consumer_does_not_hold_the_first_document(
    start_proxy, spawn_consumer, make_producer, caplog
):
    start_proxy(pub_optional_address=None)  # Not even a socket for it.
    spawn_consumer("writer")
    producer = make_producer(["writer"], optional_consumers=["viewer"], warn_after=0.2)
    run(producer, 3)  # Waits for writer only.
    producer.flush(timeout=5)  # Likewise.
    assert producer.lags()["viewer"] > 0  # Still reported as lagging, though.
    assert "'viewer'" not in caplog.text
    with pytest.raises(TimeoutError, match="viewer"):
        producer.flush(timeout=0.5, consumers=["viewer"])


def test_stalled_optional_consumer_loses_documents_instead_of_blocking(
    start_proxy, spawn_consumer, make_producer, addrs, caplog
):
    caplog.set_level("INFO")
    start_proxy(pub_optional_address=addrs.pub_optional, hwm=10)
    writer, writer_out = spawn_consumer("writer")
    viewer, viewer_out = spawn_consumer("viewer", optional=True)
    producer = make_producer(
        ["writer"], optional_consumers=["viewer"], hwm=10, checkpoint_interval=0.1
    )
    producer.wait_for_consumers(timeout=10)
    producer.flush(timeout=10, consumers=["viewer"])  # Subscribed now.
    run(producer, 3)
    producer.flush(timeout=5, consumers=["writer", "viewer"])
    assert producer.losses() == {"writer": 0, "viewer": 0}

    # The viewer stalls: the run goes through regardless, and what its queue
    # could not take is dropped and counted. The writer gets everything.
    viewer.send_signal(signal.SIGSTOP)
    start = time.monotonic()
    sender = Runner(run, producer, 2000)
    sender.join(20)
    assert not sender.is_alive()
    assert sender.exception is None
    assert time.monotonic() - start < 20
    producer.flush(timeout=10)  # Required only: no DataLossError.
    viewer.send_signal(signal.SIGCONT)
    with pytest.raises(DataLossError) as info:  # Raised when asked for by name.
        producer.flush(timeout=10, consumers=["viewer"])
    lost = producer.losses()["viewer"]
    assert info.value.losses == {"viewer": lost}
    assert lost > 0
    producer.flush(timeout=10, consumers=["viewer"])  # Reported once.
    assert producer.losses()["writer"] == 0
    (record,) = [r for r in caplog.records if "not replayed" in r.message]
    assert record.levelname == "INFO"  # Expected, so not an error.

    for proc in (writer, viewer):
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(10) == 0
    assert len(writer_out.read_text().splitlines()) == 5 + 2002
    assert len(viewer_out.read_text().splitlines()) == 5 + 2002 - lost


def test_required_consumer_still_raises(start_proxy, spawn_consumer, make_producer, addrs):
    """Sanity: with an optional one alongside, the required one is as strict as before."""
    start_proxy(pub_optional_address=addrs.pub_optional)
    writer, _ = spawn_consumer("writer")
    spawn_consumer("viewer", optional=True)
    producer = make_producer(["writer"], optional_consumers=["viewer"], checkpoint_interval=0.1)
    producer.wait_for_consumers(timeout=10)
    writer.kill()
    writer.wait(10)
    run(producer, 1)
    spawn_consumer("writer")
    with pytest.raises(DataLossError, match="'writer'"):
        producer.flush(timeout=10)
