"""Optional Consumers: they may miss documents, but never hold up the RunEngine."""

import signal
import time

import pytest
from conftest import Runner, run

from bluesky_0mq_proxy2.producer import DataLossError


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


@pytest.mark.parametrize("dead", ["writer", "viewer"])
def test_restarted_consumer_is_accounted_for_exactly(
    dead, start_proxy, spawn_consumer, make_producer, addrs
):
    """Each Consumer's lag and losses are its own, whether required or optional."""
    start_proxy(pub_optional_address=addrs.pub_optional)
    procs = {"writer": spawn_consumer("writer")[0], "viewer": spawn_consumer("viewer", True)[0]}
    producer = make_producer(["writer"], optional_consumers=["viewer"], checkpoint_interval=0.1)
    producer.wait_for_consumers(timeout=10)
    producer.flush(timeout=10, consumers=["writer", "viewer"])
    (alive,) = {"writer", "viewer"} - {dead}

    procs[dead].kill()
    procs[dead].wait(10)
    died = time.monotonic()
    run(producer, 98)  # 100 documents, which the other one confirms.
    time.sleep(1)
    producer.flush(timeout=5, consumers=[alive])
    lags = producer.lags()
    assert lags[dead] >= time.monotonic() - died - 0.2
    assert lags[alive] < 0.5

    spawn_consumer(dead, optional=dead == "viewer")
    with pytest.raises(DataLossError) as info:
        producer.flush(timeout=10, consumers=[dead])
    assert info.value.losses == {dead: 100}
    assert producer.losses()[alive] == 0
