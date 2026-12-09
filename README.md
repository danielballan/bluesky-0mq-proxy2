# bluesky-0mq-proxy2

_This document was typed by Dan Allan, Human Person. I would never ask you to
read something I could not be bothered to write._

## Goals

- Reduce jitter in the RunEngine due to blocking I/O.
- Keep a document queue outside of the RunEngine process.
- Support multiple subscribers.
- Apply backpressure to the RunEngine (block) when the queue is full.
- Enable the RunEngine process to wait for subscribers to catch up (flush).
  This is required to enable adaptive logic that needs access to external
  (e.g., Area Detector image) data via Tiled.
- Enable observability of each subscriber's approximate time lag. The enables
  the process feeding the RunEngine (e.g., blueapi, RE manager) to proactively
  wait.  It also can be monitored to detect problems.

## Happy Accidents

- The buffer may be able to sustain data acquisition through a Tiled outage of
  minutes or even hours. But given that acquisition often (and more and more)
  relies on feedback from Tiled, the utility is limited.

## Limitations

- No persistence. Everything is in RAM.
- No replay for "late subscribers." This is what Tiled Websockets provides.
- No precise queue size, only estimated delivery time lag. The 0MQ proxy does not expose it.
- No per-message delivery confirmation, but checkpoints periodically and on demand.

Overcoming these limitations could be done in 0MQ, but only with substantial
added complexity and custom code. If it comes to that, we should consider
something more heavyweight like NATS JetStream or Kafka.

## Non-Goals

- If that host that the RunEngine is running on suffers some catastrophic failure,
  any documents enqueued are forfeit. This is not any worse than the unbuffered
  scenario, in which the RunEngine would have remained blocked by I/O and the
  data points would not have been taken in the first place. We stipulate this
  because shipping documents off of the host over TCP introduces both network
  latency, in tension with the goal of reducing jitter, and new failure modes.

## Design

### Components

- Producer, subscribed to the RunEngine
- Proxy, which holds the queue
- Consumers, which receive documents from the Proxy

Crucially, the queue management is handled by 0MQ's C code, fast, battle-tested
code that we do not need to own.

### Diagram

```mermaid
flowchart LR
    subgraph host["RunEngine host (or k8s Pod)"]
        RE[RunEngine] -- "(name, doc)" --> Producer
        Producer -- "PUSH → PULL<br/>documents, CHECKPOINT" --> Proxy
    end
    Proxy -- "PUB → SUB<br/>(NODROP)" --> C1[Consumer A]
    Proxy -- "PUB → SUB<br/>(NODROP)" --> C2[Consumer B]
    C1 -. "PUSH → PULL<br/>CHECKPOINT + name" .-> Producer
    C2 -. "PUSH → PULL<br/>CHECKPOINT + name" .-> Producer
```

Solid arrows carry documents and CHECKPOINT messages; dotted arrows carry
delivery confirmations. The Proxy binds its PULL and PUB sockets and the
Producer binds its PULL socket; all other sockets connect.

### Messages

The Producer sends:
- Bluesky documents, wrapped in an envelope with any context as needed
  (e.g., username, access tags, token(s))
- CHECKPOINT messages, containing a UUID4 (unique per process) and an
  incrementing counter

The Consumer sends:
- CHECKPOINT messages, confirming delivery of all messages up to that
  point by echoing the Producer's CHECKPOINT message along with
  a Consumer name for identification

### Sockets

- Proxy:
  - Binds a PULL socket to receive messages from the Producer
  - Binds a PUB socket to send messages to Consumers

- Producer:
  - Connects a PUSH socket to send messages to the Proxy
  - Binds a PULL socket to receive delivery confirmation from Consumers

- Consumer:
  - Connects a SUB socket to receive messages from the Proxy
  - Connects a PUSH socket to send delivery confirmation from Consumers

### Backpressure

The Proxy's PUB socket is configured with NODROP, so that when a Consumer's
queue is full, PUB blocks, the Proxy stops reading from PULL, and ultimately
the Producer's PUSH socket blocks.

### Observability

The Proxy does not expose its queue size (a limitation of 0MQ). But
the Producer can periodically send CHECKPOINT messages and measure the
time lag for delivery confirmation. This can be exposed via a `/metrics`
endpoint on a tiny HTTP server on the Producer, visible to the RunEngine
control process (e.g., RE manager, blueapi) and to central metrics
collection (e.g., Prometheus).

### Synchronization

A method on the Producer can send a CHECKPOINT message via its PUSH socket
and block until it receives an echo via its PULL socket from all or from
select Consumers.

### Transport

For minimum latency, IPC transport should be used between the Producer and the
Proxy. That is, the Producer and the Proxy should run in the same host (or k8s
Pod).

It may be best to use IPC between the Proxy and its Consumers as well, for
simplicity. But because latency is less of a concern there, TCP (with CURVE for
encryption and authentication) is an option.

## Distribution

If this prototype proves useful and matures, it may be merged into the bluesky
repository and become a recommended successor to the old `bluesky-0mq-proxy`.

## Demo

Start the Proxy and a Consumer, each in its own terminal:

```sh
uv run bluesky-0mq-proxy2
uv run bluesky-0mq-proxy2-consumer
```

Then run `count([det], 5)` with simulated hardware:

```sh
uv run python examples/demo.py
```

The Consumer prints the documents. The demo waits until the Consumer has
received them all, then prints the Producer's Prometheus metrics. Stop the
Proxy and the Consumer with Ctrl+C.

Run the tests with:

```sh
uv run pytest
```
