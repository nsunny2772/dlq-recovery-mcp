import os
from pathlib import Path

from dotenv import load_dotenv
from mcp.server.mcpserver.exceptions import ToolError


def load_environment() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env", interpolate=False)


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ToolError(f"Set {name} for this backend.")
    return value


BACKEND_REQUIRED_ENV = {
    "bullmq": ("DLQ_REDIS_URL", "DLQ_BULLMQ_QUEUE"),
    "sidekiq": ("DLQ_REDIS_URL", "DLQ_SIDEKIQ_QUEUE"),
    "rabbitmq": (
        "DLQ_RABBITMQ_API_URL",
        "DLQ_RABBITMQ_QUEUE",
        "DLQ_RABBITMQ_USERNAME",
        "DLQ_RABBITMQ_PASSWORD",
    ),
    "sqs": ("DLQ_SQS_QUEUE_URL",),
    "kafka-connect": ("DLQ_KAFKA_BOOTSTRAP_SERVERS", "DLQ_KAFKA_TOPIC"),
}


def selected_backend() -> str:
    backend = os.environ.get("DLQ_PROVIDER", "").strip().lower()
    if backend == "bullm":
        backend = "bullmq"
    elif backend == "kafka":
        backend = "kafka-connect"
    supported = ", ".join(BACKEND_REQUIRED_ENV)
    if not backend:
        raise SystemExit(f"Set DLQ_PROVIDER explicitly. Supported values: {supported}.")
    if backend not in BACKEND_REQUIRED_ENV:
        raise SystemExit(f"Invalid DLQ_PROVIDER. Supported values: {supported}.")
    return backend


def validate_backend_environment(backend: str) -> None:
    missing = [
        name
        for name in BACKEND_REQUIRED_ENV[backend]
        if not os.environ.get(name, "").strip()
    ]
    if missing:
        raise SystemExit(f"Missing configuration for {backend}: {', '.join(missing)}.")
