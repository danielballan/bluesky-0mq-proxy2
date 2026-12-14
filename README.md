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
  A Consumer that restarts, or connects after documents were sent, has
  missed them for good. The Producer detects and reports this but cannot repair it.
- No precise queue size, only estimated delivery time lag. The 0MQ proxy does not expose it.
- No per-message delivery confirmation, but checkpoints periodically and on demand.
- The queue is bounded in messages, not bytes. Bluesky documents can vary in size
  from a few hundred bytes to megabytes (arrays inline in events), so the RAM held before
  backpressure engages is not bounded.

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

The Proxy's forwarding loop is a few lines of Python rather than 0MQ's
built-in proxy. The built-in one, once blocked by a stalled Consumer, cannot
be told to stop; ours checks for a stop request while blocked.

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

Every message from the Producer has three fields: a kind, a header, and a
payload. The header carries the Producer's UUID4 and `seq`, the number of
documents the Producer has sent so far, and, when a trace is active in the
Producer, its W3C `traceparent` (see "Tracing" below). The context sits under
its own key in the envelope, `{"name": ..., "doc": ..., "context": {...}}`.
Every Consumer sees it, so it is no place for a secret.

Besides the Producer's UUID and counter and its own name, the Consumer's
CHECKPOINT message carries:
- an instance id, unique per Consumer process, so that the Producer can
  tell a restarted Consumer from one that kept running (each running
  Consumer therefore needs its own name; the Producer warns when
  confirmations under one name alternate between two instances)
- `before`: the `seq` of the first message this Consumer process received
  from this Producer, that is, how many documents the Producer had sent
  before this Consumer process heard from it
- `lost`: how many documents this Consumer process has missed since then,
  judging by gaps in `seq`, or failed to process (its callback raised)
- `optional`: whether the Consumer was started as optional, so that the
  Producer can warn when the two disagree

### Sockets

- Proxy:
  - Binds a PULL socket to receive messages from the Producer
  - Binds a PUB socket to send messages to Consumers
  - Binds a second PUB socket, which drops rather than blocks, for optional
    Consumers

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

The Producer blocks inside the RunEngine's subscription callback. While it is
blocked, the RunEngine cannot pause, stop, or abort. Every Consumer is
required unless declared optional (next section), so a single required
Consumer that stops reading stalls acquisition.

A required Consumer that dies, on the other hand, holds nothing up: the Proxy
forgets it, and documents go on without it. The loss is reported (see "Loss
detection"), but only by the `flush` after the Consumer comes back. Setting
`max_lag` makes the Producer block when a required Consumer lags by more than
that many seconds, as it would for one that stopped reading, so that the
documents wait for the Consumer to restart instead.

By default the Producer blocks for as long as it takes, logging a warning
every few seconds. Setting `block_timeout` puts a limit on it: when the limit
is reached, the Producer raises an exception. The RunEngine does not ignore
exceptions from subscriptions by default, so the run fails instead of hanging.

### Optional Consumers

Some Consumers should never hold up acquisition: a live viewer, a debugging
printer, an experimental writer. The Proxy has a second PUB socket for them
(`--pub-optional`, on by default; it costs the Proxy about 15% of its
throughput when nobody is subscribed), without NODROP: when such a Consumer's
queue is full, the Proxy drops the message for it and moves on. The Producer
takes their names in `optional_consumers`. It does not wait for them before
the first document, `flush` does not wait for them or raise for what they
missed unless asked to by name, and their losses are logged at INFO. Their
lags and losses are tracked and served as metrics like everyone else's. Start
such a Consumer with `bluesky-0mq-proxy2-consumer --optional`, which connects
to the second socket. The Producer warns if a Consumer was started as optional
and it is not in `optional_consumers`, or the other way around.

Dropping is per message, so an optional Consumer that falls behind may get an
`event` without its `descriptor`, or a `stop` without its `start`. Its
callback has to tolerate that; the `seq` gap tells it something was missed,
not what.

### Observability

The Proxy does not expose its queue size (a limitation of 0MQ). But
the Producer can periodically send CHECKPOINT messages and measure the
time lag for delivery confirmation. This can be exposed via a `/metrics`
endpoint on a tiny HTTP server on the Producer, visible to the RunEngine
control process (e.g., RE manager, blueapi) and to central metrics
collection (e.g., Prometheus).

The Producer sends CHECKPOINT messages whether or not documents are flowing,
so a Consumer that dies between runs shows up as lagging right away, not at
the next run.

All three components have metrics, served at `/metrics` by
`bluesky_0mq_proxy2.metrics.MetricsServer` (the Proxy and the Consumer
command lines take `--metrics-port`). Counting them costs an integer
increment or two per message; the Consumer also times each callback.

- Producer: per Consumer, the lag, the documents it may have missed, and the
  last checkpoint it confirmed; documents sent by name, bytes and checkpoints
  sent; how often and for how long sends were blocked by backpressure (time
  the RunEngine could not proceed); how often and for how long `flush` waited;
  how long the first document waited for the Consumers to connect.
- Proxy: messages and bytes forwarded; how long it has been blocked sending to
  a Consumer whose queue is full, now and in total.
- Consumer: documents processed by name; a histogram of callback durations;
  documents it did not receive (by `seq`, so exact, unlike the Producer's
  upper bound); documents its callback raised on; checkpoints confirmed.

### Synchronization

A method on the Producer can send a CHECKPOINT message via its PUSH socket
and block until it receives an echo via its PULL socket from all or from
select Consumers.

A PUB socket delivers nothing to a Consumer that has not subscribed yet. So
before sending the first document, the Producer waits until every Consumer
has confirmed a CHECKPOINT. To do this ahead of time, and fail early if a
Consumer is missing, call `wait_for_consumers`.

### Loss detection

Documents missed by a Consumer are gone: there is no replay. The Producer can still
notice that a Consumer missed some, and say so instead of letting `flush`
report success. It detects four cases:

**A Consumer restarts.** Suppose Consumer B confirmed checkpoint 5, then
crashed. The Producer kept sending (to the other Consumers), and the Proxy
discarded B's share. B comes back, with a new instance id, and the first
message it receives has `seq` 80. B puts 80 in `before` of its next
confirmation. The Producer sees a new instance id for B, looks up the `seq` at
checkpoint 5 (say 60), and concludes that B may have missed documents 61 to
80, that is, 20 documents. ("May have" means B could have received some of 61 to 80
before it crashed, so this is an upper bound.)

**A Consumer connects late.** Same as above, with no previous instance: the
documents sent before the Consumer connected are counted as missed.

**Documents are lost in transit** (for instance, the Proxy restarts). Each
document's `seq` is one more than the previous one's, so the Consumer notices a
gap, counts the missing documents in `lost`, and reports it in every
confirmation.

**A Consumer fails to process a document.** When its callback raises, the
Consumer logs the exception, counts the document in `lost` too, and carries
on with the next one.

After any of these, the next `flush` raises `DataLossError`, naming each
affected Consumer and how many documents it may have missed. The `flush` after
that succeeds: the Consumer has everything sent since. Totals since the
Producer started are available from `losses()` and in the metrics.

### Tracing

The Producer and the Consumer create OpenTelemetry spans through the API,
which does nothing until the application installs a tracer provider (as
bluesky and ophyd do). The spans, all named `bluesky_0mq_proxy2.<what>`:

- `flush`, in the Producer, for as long as `flush` waits.
- `wait_for_consumers`, in the Producer, for as long as the first document
  waits for the Consumers to connect.
- `catch_up`, in the Producer, for as long as a document waits for a
  Consumer lagging by more than `max_lag`.
- `blocked`, in the Producer, for as long as a send is blocked by
  backpressure, with the lagging Consumers as an attribute.
- `consume`, in the Consumer, around the callback for each document, with
  the document name and the Consumer name as attributes.

The Producer injects the context of the span that is active when it sends a document
into the header, and the Consumer makes its `consume` span a child of it. So
when the application wraps a plan in a span, every Consumer's work on the
documents, in another process, shows up in the same trace (blueapi and the
queue server are the applications in mind; bluesky's own `Bluesky RunEngine
run` span is not made current, so documents do not attach to it by
themselves). Documents sent when no span is active are each their own trace, on the
Consumer side only. The Producer does not open a span per document, which
would cost on the RunEngine thread; the Consumer does, which sampling in its
tracer provider can thin out.

The command-line Consumer and the demo install a tracer provider when
`OTEL_EXPORTER_OTLP_ENDPOINT` is set (`bluesky_0mq_proxy2.tracing.setup_from_env`;
needs the `otel` extra). `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER` and
`OTEL_TRACES_SAMPLER_ARG` apply as usual.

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

To see the startup handshake, run the demo with the Proxy but no Consumer: it blocks
before the first document, warning periodically, and proceeds once the Consumer is
started. Loss detection needs a Consumer or the Proxy to die while a Producer
keeps running.

To see the metrics, start the Proxy and the Consumer with `--metrics-port 9301`
and `--metrics-port 9302`, then `curl localhost:9301/metrics` (and 9302) while
or after the demo runs. The demo prints the Producer's own metrics.

To see the trace, export `OTEL_EXPORTER_OTLP_ENDPOINT` (for instance
`http://localhost:4318` for a local Jaeger) in the terminals of the Consumer
and the demo before starting them. The demo's `demo plan` span then has the
Producer's `flush` and the Consumer's eight `consume` spans under it, next to
bluesky's and ophyd's own spans.

Run the tests with:

```sh
uv run pytest
```
