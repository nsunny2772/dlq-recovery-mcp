import argparse
import asyncio
from typing import Annotated

from langchain_core.tools import StructuredTool
from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.types import ToolAnnotations
from pydantic import Field

from .adapters.kafka_connect import read_kafka_failures
from .adapters.rabbitmq import read_rabbitmq_stats
from .adapters.sqs import read_sqs_stats
from .config import load_environment, selected_backend, validate_backend_environment
from .models import FailedJobsPage, KafkaFailuresPage, QueueStats
from .redis_runtime import PageLimit, PageOffset, redis_lifespan

SERVER_NAME = "DLQ Recovery Inspector"
READ_ONLY_TOOL = ToolAnnotations(read_only_hint=True, open_world_hint=False)

mcp = MCPServer(SERVER_NAME, lifespan=redis_lifespan)


@mcp.tool(annotations=READ_ONLY_TOOL)
async def list_failed_jobs(
    ctx: Context[StructuredTool, object],
    limit: PageLimit = 20,
    offset: PageOffset = 0,
) -> FailedJobsPage:
    """List retained failed jobs from the configured BullMQ or Sidekiq queue, newest first.

    Start at offset 0 and pass the returned next_offset to continue. A null
    next_offset marks the end. Jobs can shift between pages as the queue changes.
    Retention depends on backend settings and queue activity. Sidekiq pages
    through the global Dead set and filters to the configured queue, so even
    an empty page may have a next_offset.
    """
    tool = ctx.request_context.lifespan_context
    return await tool.ainvoke({"limit": limit, "offset": offset})


def configured_server() -> MCPServer:
    load_environment()
    backend = selected_backend()
    validate_backend_environment(backend)
    if backend in {"bullmq", "sidekiq"}:
        return mcp

    server = MCPServer(SERVER_NAME)
    if backend == "rabbitmq":
        server.tool(name="get_dlq_stats", annotations=READ_ONLY_TOOL)(
            read_rabbitmq_stats
        )
    elif backend == "sqs":

        @server.tool(annotations=READ_ONLY_TOOL)
        async def get_dlq_stats() -> QueueStats:
            """Get approximate SQS DLQ counts without receiving messages."""
            return await asyncio.to_thread(read_sqs_stats)
    elif backend == "kafka-connect":

        @server.tool(annotations=READ_ONLY_TOOL)
        async def list_dlq_records(
            partition: Annotated[int, Field(ge=0, le=2**31 - 1)],
            offset: PageOffset | None = None,
            limit: PageLimit = 20,
        ) -> KafkaFailuresPage:
            """Read Kafka Connect DLQ record metadata from one topic partition.

            Omit offset to start at the earliest retained record. Use the returned
            next_offset to continue. A null next_offset means the end of the scan.
            """
            return await asyncio.to_thread(
                read_kafka_failures, partition, offset, limit
            )

    return server


def main() -> None:
    parser = argparse.ArgumentParser(description=mcp.name)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default="stdio",
        help="MCP transport (default: %(default)s)",
    )
    args = parser.parse_args()
    server = configured_server()
    if args.transport == "stdio":
        server.run(transport="stdio")
        return
    server.run(
        transport="streamable-http",
        host="127.0.0.1",
        port=args.port,
        json_response=True,
        stateless_http=True,
    )


if __name__ == "__main__":
    main()
