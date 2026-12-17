"""Mistakes with Consumer names: the Producer says what is wrong.

The Proxy, the Producer and each Consumer are given Consumer names
separately. The Proxy reports its required names, and whom it is waiting
for, to the Producer. A second Consumer with a name in use is ignored.
"""

import time

import pytest
from conftest import run

from bluesky_0mq_proxy2.producer import BlockedError


def ignore(envelope):
    pass


def test_consumer_the_proxy_was_not_told_about(start_proxy, run_consumer, make_producer, caplog):
    start_proxy(required=("a",))
    run_consumer("a", ignore)
    run_consumer("x", ignore)  # Running and connected, but the Proxy sends it nothing.
    producer = make_producer(["a", "x"], warn_after=100)
    with pytest.raises(
        BlockedError, match=r"to connect: \['x'\]; the Proxy sends nothing to \['x'\]"
    ):
        producer.wait_for_consumers(timeout=3)
    assert "['x'] are required here but not by the Proxy" in caplog.text


def test_consumer_the_producer_was_not_told_about(
    start_proxy, run_consumer, make_producer, caplog
):
    start_proxy(required=("a", "y"))  # y is not running.
    run_consumer("a", ignore)
    producer = make_producer(["a"], warn_after=100, checkpoint_interval=0.2)
    producer.wait_for_consumers(timeout=5)
    producer("start", {"uid": "s1"})
    # The healthy Consumer a is behind only because the Proxy waits for y.
    with pytest.raises(
        TimeoutError, match=r"\['a'\]; the Proxy is waiting for 'y' \(not connected\)"
    ):
        producer.flush(timeout=3)
    assert "['y'] are required by the Proxy but not here" in caplog.text


def test_second_required_consumer_with_a_name_in_use_is_ignored(
    start_proxy, run_consumer, make_producer
):
    """It cannot take the stream: the first one receives every document."""
    start_proxy(required=("a",))
    first, second = [], []
    run_consumer("a", first.append)
    producer = make_producer(["a"])
    producer.wait_for_consumers(timeout=5)
    run(producer, 1)
    producer.flush(timeout=5)
    run_consumer("a", second.append)
    time.sleep(0.5)  # Connected by now, were it going to be sent anything.
    run(producer, 1)
    producer.flush(timeout=5)
    assert [e["name"] for e in first] == ["start", "event", "stop"] * 2
    assert second == []
    assert producer.losses() == {"a": 0}
