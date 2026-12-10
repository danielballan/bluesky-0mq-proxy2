"""Serve metrics to Prometheus.

The Producer, the Proxy and the Consumer each have a `metrics` method that
returns a list of `Metric`. `MetricsServer` serves them over HTTP at
``/metrics``. The HTTP server is imported only when one is started.
"""

import logging
import threading
from collections import namedtuple

logger = logging.getLogger("bluesky_0mq_proxy2")

PREFIX = "bluesky_0mq_proxy2"

Metric = namedtuple("Metric", ["name", "kind", "help", "samples"])
Metric.__doc__ = """One metric family, as in the Prometheus text format.

Attributes
----------
name : str
    Without the ``bluesky_0mq_proxy2_`` prefix, which `format_metrics` adds.
kind : str
    ``"gauge"``, ``"counter"`` or ``"histogram"``.
help : str
    One line describing the metric.
samples : list of (suffix, labels, value)
    ``suffix`` is ``""`` for a plain sample, or ``"_bucket"``, ``"_sum"`` or
    ``"_count"`` for a histogram (see `histogram_samples`); ``labels`` is a
    dict.
"""


def histogram_samples(bounds, counts, total):
    """Return the samples of a histogram.

    Parameters
    ----------
    bounds : sequence of float
        Upper bounds of the buckets, ascending. The last bucket, up to
        ``+Inf``, is implied.
    counts : sequence of int
        Observations in each bucket, one more than ``bounds``.
    total : float
        Sum of all observations.
    """
    samples = []
    cumulative = 0
    for bound, count in zip([*bounds, "+Inf"], counts):
        cumulative += count
        samples.append(("_bucket", {"le": bound}, cumulative))
    samples.append(("_sum", {}, total))
    samples.append(("_count", {}, cumulative))
    return samples


def format_metrics(source):
    """Return ``source.metrics()`` in the Prometheus text exposition format.

    Parameters
    ----------
    source : Producer, Proxy or Consumer
        Anything with a ``metrics`` method returning a list of `Metric`.
    """
    lines = []
    for metric in source.metrics():
        name = f"{PREFIX}_{metric.name}"
        lines.append(f"# HELP {name} {metric.help}")
        lines.append(f"# TYPE {name} {metric.kind}")
        for suffix, labels, value in metric.samples:
            lines.append(f"{name}{suffix}{_format_labels(labels)} {value}")
    return "\n".join(lines) + "\n"


class MetricsServer:
    """Serve a component's metrics over HTTP at ``/metrics``, in a background thread.

    Parameters
    ----------
    source : Producer, Proxy or Consumer
        Anything with a ``metrics`` method returning a list of `Metric`.
    host : str, optional
        Address to listen on. Only this host can connect by default; use
        ``"0.0.0.0"`` for Prometheus on another host, which also needs the
        port opened in the host firewall.
    port : int, optional
        Port to listen on. By default, a free port is chosen.

    Attributes
    ----------
    port : int
        The port listened on.

    Examples
    --------
    >>> server = MetricsServer(producer, port=9100)
    >>> server.close()  # before producer.close()
    """

    def __init__(self, source, host="127.0.0.1", port=0):
        import http.server  # Only where metrics are served.

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/metrics":
                    self.send_error(404)
                    return
                body = format_metrics(source).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass  # One line per scrape is noise.

        self._server = http.server.ThreadingHTTPServer((host, port), Handler)
        self.port = self._server.server_address[1]
        threading.Thread(
            target=self._server.serve_forever, name="metrics", daemon=True
        ).start()
        logger.info("Serving metrics at http://%s:%d/metrics", host, self.port)

    def close(self):
        """Stop serving."""
        self._server.shutdown()
        self._server.server_close()


def add_arguments(parser):
    """Add ``--metrics-port`` and ``--metrics-host`` to an argument parser."""
    parser.add_argument(
        "--metrics-port",
        type=int,
        help="serve Prometheus metrics at /metrics on this port (default: not served)",
    )
    parser.add_argument(
        "--metrics-host",
        default="127.0.0.1",
        help="address to serve metrics on (default: %(default)s)",
    )


def serve_from_arguments(source, args):
    """Start a `MetricsServer` if ``--metrics-port`` was given. Returns it or None."""
    if args.metrics_port is None:
        return None
    return MetricsServer(source, args.metrics_host, args.metrics_port)


def _format_labels(labels):
    if not labels:
        return ""
    inner = ",".join(f'{key}="{_escape(str(value))}"' for key, value in labels.items())
    return "{" + inner + "}"


def _escape(label_value):
    """Escape a Prometheus label value."""
    return label_value.replace("\\", r"\\").replace('"', r"\"").replace("\n", r"\n")
