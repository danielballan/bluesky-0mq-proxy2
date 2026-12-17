# bluesky-0mq-proxy2

_This document was typed by Dan Allan, Human Person. I would never ask you to
read something I could not be bothered to write._

## Goals

- Reduce jitter in the RunEngine due to blocking I/O.
- Keep a document queue outside of the RunEngine process.
- Wrap documents with additional context (e.g., access tags, username) outside
  of the RunEngine process.
- Support multiple required and optional consumers.
- Apply backpressure to the RunEngine (block) when the queue to any required
  consumer is full due to lag or disconnection.
- Enable the RunEngine process to wait for certain consumers to catch up
  (flush).  This is required to enable adaptive logic that needs access to
  external (e.g., Area Detector image) data via Tiled.
- Enable observability of each consumer's approximate time lag. This enables
  the process feeding the RunEngine (e.g., blueapi, RE manager) to proactively
  wait.  It also can be monitored to detect problems.

## Happy Accidents

- The buffer may be able to sustain data acquisition through a Tiled outage of
  minutes or even hours. But given that acquisition often (and more and more)
  relies on feedback from Tiled, the utility is limited.

## Limitations

- No persistence. Everything is in RAM.
- No replay for "late subscribers." This is what Tiled Websockets provides.
  A required Consumer that restarts has missed the documents queued for it
  when it stopped; an optional Consumer has missed everything sent while it
  was away or before it connected. The Producer detects and reports this but
  cannot repair it.
- No per-message delivery confirmation, but checkpoints periodically and on demand.
- The queue is bounded in messages, not bytes. Bluesky documents can vary in size
  from a few hundred bytes to megabytes (arrays inline in events), so the RAM
  held before backpressure engages is not bounded.
- One host. Every socket is a UNIX socket. TCP, which would need encryption,
  authentication and heartbeats, is not supported.

Overcoming these limitations could be done in 0MQ, but only with substantial
added complexity and custom code. If it comes to that, we should consider
something more heavyweight like NATS JetStream or Kafka.

## Non-Goals

- If that host that the RunEngine is running on suffers some catastrophic failure,
  any documents enqueued are forfeit. This is not any worse than the unbuffered
  scenario, in which the RunEngine would have remained blocked by I/O and the
  data points would not have been taken in the first place. We stipulate this
  because shipping documents off of the host over TCP introduces new failure modes
  and network latency, in tension with the goal of reducing jitter.

## Design

### Components

- Producer, subscribed to the RunEngine
- Wrapper, which provides additional context (e.g., username, access tags)
- Proxy, which holds the queue
- Required and Optional Consumers, which receive documents from the Proxy

The Proxy is _not_ the built-in C implementation provided by 0MQ. Instead, it
is implemented in Python. This gives us increased visibility into the flow of
documents and increased flexibility for supporting a combination of blocking
and non-blocking (lossy) consumers.

### Diagram

```mermaid
flowchart TB
    subgraph host["RunEngine host (or k8s Pod)"]
        RE[RunEngine] -- "(name, doc)" --> Producer
        Producer -- "PUSH → PULL<br/>documents, CHECKPOINT" --> Wrapper
        Wrapper -- "PUSH → PULL" --> Proxy
    end
    Proxy -- "ROUTER → DEALER<br/>by name" --> C1[Required Consumer A]
    Proxy -- "PUB → SUB<br/>(drops when behind)" --> C2[Optional Consumer B]
    C1 -. "PUSH → PULL<br/>CHECKPOINT + name, HELLO" .-> Producer
    C2 -. "PUSH → PULL<br/>CHECKPOINT + name, HELLO" .-> Producer
    Proxy -. "PUSH → PULL<br/>STATUS" .-> Producer
```

Solid arrows carry documents and CHECKPOINT messages; dotted arrows carry
delivery confirmations and what the Consumers and the Proxy report about
themselves. The Proxy binds its PULL, ROUTER, and PUB sockets; the Wrapper
and the Producer bind their PULL sockets; all other sockets connect.

### Messages

The Producer sends:
- Bluesky documents, in an envelope with any context of its own
- CHECKPOINT messages, containing a UUID4 (unique per process) and an
  incrementing counter

The Wrapper sends:
- Bluesky documents, forwarded from the Producer, with any context as needed
  (e.g., username, access tags) merged into the envelope, over the Producer's
  own entries on a conflict
- CHECKPOINT messages, forwarded from the Producer as is

The Consumer sends:
- CHECKPOINT messages, confirming delivery of all messages up to that
  point by echoing the Producer's CHECKPOINT message along with
  a Consumer name for identification
- HELLO messages, once a second, with its name and instance id, whether or
  not it is receiving anything

The Proxy sends, to the Producer:
- STATUS messages, once a second, with the names of its required Consumers
  and which of them it is waiting for (not connected, or queue full)

Every message from the Producer has three fields: a kind, a header, and a
payload. The header carries the Producer's UUID4 and `seq`, the number of
documents the Producer has sent so far, and, when a trace is active in the
Producer, its W3C `traceparent` (see "Tracing" below). The context sits under
its own key in the envelope, `{"name": ..., "doc": ..., "context": {...}}`.
Every Consumer receives it, so it can carry signatures but it must not
carry secrets.

Besides the Producer's UUID and counter and its own name, the Consumer's
CHECKPOINT message carries:
- an instance id, unique per Consumer process, so that the Producer can
  tell a restarted Consumer from one that kept running (each running
  Consumer therefore needs its own name; the Producer warns when two are
  running under one)
- `before`: the `seq` of the first message this Consumer process received
  from this Producer, that is, how many documents the Producer had sent
  before this Consumer process heard from it
- `lost`: how many documents this Consumer process has missed since then,
  judging by gaps in `seq`, or failed to process (its callback raised)
- `optional`: whether the Consumer was started as optional, so that the
  Producer can warn when the two disagree

### Sockets

- Proxy:
  - Binds a PULL socket to receive messages from the Wrapper
  - Binds a ROUTER socket for required Consumers, whose names (0...N) are
    given at Proxy startup. Each message is sent to each name; the send
    blocks while that Consumer's queue is full or it is not connected.
  - Binds a PUB socket, which drops rather than blocks, for optional
    Consumers
  - Connects a PUSH socket to report its status to the Producer

- Producer:
  - Connects a PUSH socket to send messages to the Wrapper
  - Binds a PULL socket to receive delivery confirmations and hellos from
    Consumers, and the Proxy's status

- Wrapper:
  - Binds a PULL socket to receive messages from the Producer
  - Connects a PUSH socket to send messages to the Proxy

- Required Consumer:
  - Connects a DEALER socket, with its name as the routing identity, to
    receive messages from the Proxy. One process per name: a newcomer with
    the same name takes the stream over, and the one it displaced receives
    nothing more, with no error of its own; the Producer warns.
  - Connects PUSH sockets to send delivery confirmations and hellos to the
    Producer

- Optional Consumer:
  - Connects a SUB socket to receive messages from the Proxy
  - Connects PUSH sockets to send delivery confirmations and hellos to the
    Producer

### Consumer names

The Proxy and the Producer are each given the names of the required
Consumers, and each Consumer its own. The Producer, which hears from all of
them, reports the mistakes: it warns when the Proxy's required Consumers
differ from its own, and when two Consumers are running under one name; and
when it waits or times out, it says which Consumer the Proxy is waiting for.

### Backpressure

Documents flow to each required Consumer through a chain of bounded queues,
from the Producer through the Wrapper and the Proxy. When a required
Consumer's queue is full, or it is disconnected, the Proxy stops forwarding;
when the queues upstream of it reach their configurable high water mark, the
Producer blocks.

The Producer blocks inside the RunEngine's subscription callback. While it is
blocked, the RunEngine cannot pause, stop, or abort. A single required Consumer
that stops reading stalls acquisition.

A required Consumer that dies holds acquisition up the same way: the Proxy
waits for a process with its name to connect again. Only the messages already
queued for the dead one are lost, and reported (see "Loss detection").
Setting `max_lag` makes the Producer block as soon as a required Consumer
lags by more than that many seconds, before the queues fill.

By default the Producer blocks for as long as it takes, logging a warning
every few seconds. Setting `block_timeout` puts a limit on it: when the limit
is reached, the Producer raises an exception. The RunEngine does not ignore
exceptions from subscriptions by default, so the run fails instead of hanging.

### Optional Consumers

Some Consumers should never hold up acquisition: a live viewer, a debugging
printer, an experimental writer. The Proxy has a PUB socket for them
(on by default; `--no-pub-optional` turns it off). When such a Consumer's
queue is full, the Proxy drops the message for it and moves on. The Producer
takes their names in `optional_consumers`. It does not wait for them before
the first document, `flush` does not wait for them or raise for what they
missed unless asked to by name, and their losses are logged at INFO. Their
lags and losses are tracked and served as metrics like everyone else's. Start
such a Consumer with `bluesky-0mq-proxy2-consumer --optional`, which connects
to it. The Producer warns if a Consumer was started as optional and it is not
in `optional_consumers`, or the other way around.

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

All four components have metrics, served at `/metrics` by
`bluesky_0mq_proxy2.metrics.MetricsServer` (the Wrapper, Proxy and Consumer
command lines take `--metrics-port`). Counting them costs an integer
increment or two per message; the Consumer also times each callback.

- Producer: per Consumer, the lag, the documents it may have missed, and the
  last checkpoint it confirmed; documents sent by name, bytes and checkpoints
  sent; how often and for how long sends were blocked by backpressure (time
  the RunEngine could not proceed); how often and for how long `flush` waited;
  how long the first document waited for the Consumers to connect.
- Wrapper: messages and bytes forwarded; documents wrapped, and documents
  forwarded as they came because they could not be parsed; how long it has
  been blocked sending to the Proxy, now and in total.
- Proxy: messages and bytes forwarded; how long it has been blocked sending
  to each required Consumer (queue full, or disconnected), now and in total.
- Consumer: documents processed by name; a histogram of callback durations;
  documents it did not receive (by `seq`, so exact, unlike the Producer's
  upper bound); documents its callback raised on; checkpoints confirmed.

### Synchronization

A method on the Producer can send a CHECKPOINT message via its PUSH socket
and block until it receives an echo via its PULL socket from all or from
select Consumers.

The Proxy holds documents for a required Consumer that has not connected
yet, so none are lost to a late start. Still, before sending the first
document, the Producer waits until every required Consumer has confirmed a
CHECKPOINT, catching a missing or misnamed Consumer before data flows. To do
this ahead of time, call `wait_for_consumers`.

### Loss detection

Documents missed by a Consumer are gone: there is no replay. The Producer can
still notice that a Consumer missed some, and say so instead of letting `flush`
report success. It detects four cases:

**A Consumer restarts.** Suppose required Consumer B confirmed checkpoint 5,
then crashed. The messages already queued for B are dropped with its
connection; later ones wait. B comes back, with a new instance id, and the first
message it receives has `seq` 80. B puts 80 in `before` of its next
confirmation. The Producer sees a new instance id for B, looks up the `seq` at
checkpoint 5 (say 60), and concludes that B may have missed documents 61 to
80, that is, 20 documents. ("May have" means B could have received some of 61 to 80
before it crashed, so this is an upper bound.)

**An optional Consumer connects late.** Same as above, with no previous
instance: the documents sent before it subscribed are counted as missed.
(Documents for a required Consumer wait, so a late start loses nothing.)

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

For minimum latency, IPC transport should be used between the Producer, the
Wrapper, and the Proxy. That is, they should run in the same host (or k8s
Pod).

IPC is used between the Proxy and its Consumers as well, with access
controlled by the permissions on the UNIX sockets. TCP is not supported (see
"Limitations").

## Distribution

If this prototype proves useful and matures, it may be merged into the bluesky
repository and become a recommended successor to the old `bluesky-0mq-proxy`.

## Demo

Start the Proxy, the Wrapper and a Consumer, each in its own terminal:

```sh
uv run bluesky-0mq-proxy2 --required stdout
uv run bluesky-0mq-proxy2-wrapper --context '{"username": "demo"}'
uv run bluesky-0mq-proxy2-consumer
```

Then run `count([det], 5)` with simulated hardware:

```sh
uv run python examples/demo.py
```

The Consumer prints the documents. The demo waits until the Consumer has
received them all, then prints the Producer's Prometheus metrics. Stop the
Proxy, the Wrapper and the Consumer with Ctrl+C.

To see the startup handshake, run the demo with the Proxy and the Wrapper but
no Consumer: it blocks before the first document, warning periodically, and
proceeds once the Consumer is started. Loss detection needs a Consumer or the
Proxy to die while a Producer keeps running.

To see the metrics, start the Proxy, the Wrapper and the Consumer with
`--metrics-port 9301`, `9302` and `9303`, then `curl localhost:9301/metrics`
(and 9302, 9303) while or after the demo runs. The demo prints the Producer's
own metrics. The Consumer prints each document's name and content, not its
context; the Wrapper's `wrapper_documents_wrapped_total` counts the eight
documents it added the context to.

To see the trace, export `OTEL_EXPORTER_OTLP_ENDPOINT` (for instance
`http://localhost:4318` for a local Jaeger) in the terminals of the Consumer
and the demo before starting them. The demo's `demo plan` span then has the
Producer's `flush` and the Consumer's eight `consume` spans under it, next to
bluesky's and ophyd's own spans.

Run the tests with:

```sh
uv run pytest
```
