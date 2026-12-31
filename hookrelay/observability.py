"""Structured JSON logs carrying a request ID, plus Prometheus metrics."""

from __future__ import annotations

import contextvars
import json
import logging
import sys
import time

from prometheus_client import Counter, Gauge, Histogram

request_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            "request_id": request_id_var.get(),
        }
        for k, v in getattr(record, "extra_fields", {}).items():
            out[k] = v
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    logging.getLogger("uvicorn.access").disabled = True  # replaced by our own access log


def log(logger: logging.Logger, level: int, msg: str, **fields) -> None:
    logger.log(level, msg, extra={"extra_fields": fields})


# --- metrics -------------------------------------------------------------------------
HTTP_REQUESTS = Counter("hookrelay_http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram(
    "hookrelay_http_request_seconds",
    "HTTP request latency",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
EVENTS_INGESTED = Counter("hookrelay_events_ingested_total", "Events accepted", ["result"])
DELIVERIES = Counter("hookrelay_deliveries_total", "Delivery attempts by outcome", ["outcome"])
DELIVERY_LATENCY = Histogram(
    "hookrelay_delivery_seconds",
    "Outbound webhook request latency",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
QUEUE_DEPTH = Gauge("hookrelay_queue_depth", "Messages waiting", ["queue"])
CIRCUIT_OPEN = Counter("hookrelay_circuit_opened_total", "Times an endpoint circuit opened")
RATE_LIMITED = Counter("hookrelay_rate_limited_total", "Requests rejected by the rate limiter")
