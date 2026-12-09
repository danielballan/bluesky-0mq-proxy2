"""Serve a Producer's metrics to Prometheus.

Optional: import this only where metrics are wanted.
"""

import http.server
import logging
import threading

logger = logging.getLogger("bluesky_0mq_proxy2")

PREFIX = "bluesky_0mq_proxy2"


def format_metrics(producer):
    """Return a Producer's metrics in the Prometheus text exposition format.

    Parameters
    ----------
    producer : Producer

    Returns
    -------
    str
        Each Consumer's lag (see `Producer.lags`) and documents possibly
        missed (see `Producer.losses`), and the numbers of documents, bytes
        and checkpoints sent.
    """
    lines = [
        f"# HELP {PREFIX}_consumer_lag_seconds Seconds since the first "
        "checkpoint the Consumer has not confirmed was sent; 0 if up to date.",
        f"# TYPE {PREFIX}_consumer_lag_seconds gauge",
    ]
    for name, lag in sorted(producer.lags().items()):
        lines.append(f'{PREFIX}_consumer_lag_seconds{{consumer="{_escape(name)}"}} {lag}')
    lines += [
        f"# HELP {PREFIX}_consumer_documents_lost_total Documents the Consumer "
        "may have missed, which are not replayed.",
        f"# TYPE {PREFIX}_consumer_documents_lost_total counter",
    ]
    for name, lost in sorted(producer.losses().items()):
        lines.append(
            f'{PREFIX}_consumer_documents_lost_total{{consumer="{_escape(name)}"}} {lost}'
        )
    lines += [
        f"# HELP {PREFIX}_documents_sent_total Documents sent to the Proxy.",
        f"# TYPE {PREFIX}_documents_sent_total counter",
        f"{PREFIX}_documents_sent_total {producer.documents_sent}",
        f"# HELP {PREFIX}_bytes_sent_total Bytes of serialized documents sent to the Proxy.",
        f"# TYPE {PREFIX}_bytes_sent_total counter",
        f"{PREFIX}_bytes_sent_total {producer.bytes_sent}",
        f"# HELP {PREFIX}_checkpoints_sent_total Checkpoints sent to the Proxy.",
        f"# TYPE {PREFIX}_checkpoints_sent_total counter",
        f"{PREFIX}_checkpoints_sent_total {producer.checkpoints_sent}",
    ]
    return "\n".join(lines) + "\n"


class MetricsServer:
    """Serve a Producer's metrics over HTTP at ``/metrics``, in a background thread.

    Parameters
    ----------
    producer : Producer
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

    def __init__(self, producer, host="127.0.0.1", port=0):
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/metrics":
                    self.send_error(404)
                    return
                body = format_metrics(producer).encode()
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


def _escape(label_value):
    """Escape a Prometheus label value."""
    return label_value.replace("\\", r"\\").replace('"', r"\"").replace("\n", r"\n")
