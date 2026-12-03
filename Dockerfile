FROM python:3.12-slim AS build

COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never

COPY pyproject.toml uv.lock README.md LICENSE ./
COPY dlq_recovery/ ./dlq_recovery/
RUN uv sync --locked --no-dev --no-editable

FROM python:3.12-slim

WORKDIR /app
COPY --from=build /app/.venv /app/.venv
USER 65532:65532
ENTRYPOINT ["/app/.venv/bin/dlq-recovery-mcp", "--transport", "stdio"]
