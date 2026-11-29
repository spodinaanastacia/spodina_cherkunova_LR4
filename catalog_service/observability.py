import logging
import json
import time
from datetime import datetime, timezone
from fastapi import FastAPI, Request, Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.propagate import set_global_textmap
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

# --- 1. Метрики Prometheus ---
HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["service", "method", "endpoint", "status"]
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "endpoint"]
)
ERRORS_TOTAL = Counter(
    "errors_total",
    "Total errors count",
    ["service", "endpoint", "status"]
)


# --- 2. JSON-логирование с привязкой к trace_id ---
class JsonFormatter(logging.Formatter):
    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        span = trace.get_current_span()
        span_ctx = span.get_span_context()
        trace_id = format(span_ctx.trace_id, "032x") if span_ctx and span_ctx.is_valid else "00000000000000000000000000000000"

        log_record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service_name": self.service_name,
            "level": record.levelname,
            "trace_id": trace_id,
            "message": record.getMessage()
        }
        return json.dumps(log_record, ensure_ascii=False)


def get_json_logger(service_name: str) -> logging.Logger:
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter(service_name))
        logger.addHandler(handler)
    logger.propagate = False
    return logger


# --- 3. Единая инициализация Observability для FastAPI ---
def setup_observability(app: FastAPI, service_name: str):
    # Настройка OpenTelemetry + W3C Propagation
    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    processor = BatchSpanProcessor(
        OTLPSpanExporter(endpoint="http://jaeger:4318/v1/traces")
    )
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)
    set_global_textmap(TraceContextTextMapPropagator())

    # Автоматическая трассировка входящих запросов FastAPI и исходящих httpx
    FastAPIInstrumentor.instrument_app(app)
    HTTPXClientInstrumentor().instrument()

    logger = get_json_logger(service_name)

    # Middleware для сбора метрик и логирования каждого запроса
    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        if request.url.path == "/metrics":
            return await call_next(request)

        start_time = time.time()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception as exc:
            logger.error(f"Unhandled exception on {request.method} {request.url.path}: {exc}")
            raise
        finally:
            duration = time.time() - start_time
            endpoint = request.url.path
            HTTP_REQUESTS_TOTAL.labels(
                service=service_name,
                method=request.method,
                endpoint=endpoint,
                status=str(status_code)
            ).inc()
            HTTP_REQUEST_DURATION.labels(
                service=service_name,
                endpoint=endpoint
            ).observe(duration)

            if status_code >= 400:
                ERRORS_TOTAL.labels(
                    service=service_name,
                    endpoint=endpoint,
                    status=str(status_code)
                ).inc()
                logger.error(f"{request.method} {endpoint} -> {status_code} ({duration:.3f}s)")
            else:
                logger.info(f"{request.method} {endpoint} -> {status_code} ({duration:.3f}s)")

    # Эндпоинт для Prometheus
    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return logger, trace.get_tracer(service_name)
