"""Export traces to an OTLP endpoint, if one is configured.

The Producer and the Consumer create spans through the OpenTelemetry API,
which does nothing until the application installs a tracer provider. An
application with its own OpenTelemetry setup needs nothing from here. For
the command-line Consumer and the demo, `setup_from_env` installs one when
the standard environment variable points at a collector. This requires the
``otel`` extra (``pip install bluesky-0mq-proxy2[otel]``).
"""

import logging
import os

logger = logging.getLogger("bluesky_0mq_proxy2")


def setup_from_env(service_name):
    """Install a tracer provider exporting to ``OTEL_EXPORTER_OTLP_ENDPOINT``.

    Does nothing if the variable is unset, or if a provider is already
    installed. ``OTEL_SERVICE_NAME`` overrides ``service_name``. Sampling can
    be configured with ``OTEL_TRACES_SAMPLER`` and ``OTEL_TRACES_SAMPLER_ARG``.

    Parameters
    ----------
    service_name : str
        Default ``service.name`` resource attribute, by which the traces are
        found in the tracing backend.

    Returns
    -------
    bool
        Whether a provider was installed.
    """
    if not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return False
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        logger.warning(
            "OTEL_EXPORTER_OTLP_ENDPOINT is set but the OpenTelemetry SDK or OTLP "
            "exporter is not installed (the `otel` extra); traces are not exported."
        )
        return False
    if isinstance(trace.get_tracer_provider(), TracerProvider):
        return False  # The application has one already.
    resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", service_name)})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    logger.info("Exporting traces to %s", os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"])
    return True
