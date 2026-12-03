import argparse
import asyncio
import os
import random
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated
from urllib.parse import parse_qs, urlsplit

from dotenv import load_dotenv
from langchain_core.tools import StructuredTool
from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    MaxConnectionsError,
    NoPermissionError,
    RedisError,
)
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
)
from redis.exceptions import (
    TimeoutError as RedisTimeoutError,
)

from .bullmq_reader import FailedJobsPage, read_failed_jobs

READ_DEADLINE_SECONDS = 5
MAX_READ_RETRIES = 2
PageLimit = Annotated[int, Field(ge=1, le=100)]
PageOffset = Annotated[int, Field(ge=0, le=2**63 - 101)]


@asynccontextmanager
async def redis_lifespan(_server: MCPServer[StructuredTool]):
    load_dotenv(Path(__file__).resolve().parents[1] / ".env", interpolate=False)
    redis_url = os.environ.get("DLQ_REDIS_URL")
    queue_name = os.environ.get("DLQ_BULLMQ_QUEUE")
    prefix = os.environ.get("DLQ_BULLMQ_PREFIX", "bull")
    if not redis_url or not queue_name:
        raise RuntimeError("Set DLQ_REDIS_URL and DLQ_BULLMQ_QUEUE on the MCP server.")
    if not prefix or ":" in queue_name:
        raise RuntimeError(
            "Set a nonempty BullMQ prefix and a queue name without colons."
        )
    username = os.environ.get("DLQ_REDIS_USERNAME")
    password = os.environ.get("DLQ_REDIS_PASSWORD")
    if username and not password:
        raise RuntimeError("Set DLQ_REDIS_PASSWORD when supplying DLQ_REDIS_USERNAME.")

    try:
        url = urlsplit(redis_url)
        query = parse_qs(url.query, keep_blank_values=True)
    except ValueError:
        raise RuntimeError("Invalid DLQ_REDIS_URL configuration.") from None
    if (username is not None or password is not None) and (
        url.username is not None
        or url.password is not None
        or "username" in query
        or "password" in query
    ):
        raise RuntimeError(
            "Supply Redis credentials in DLQ_REDIS_URL or separate variables."
        )

    try:
        redis = Redis.from_url(
            redis_url,
            username=username,
            password=password,
            decode_responses=True,
            socket_connect_timeout=1,
            socket_timeout=1,
            max_connections=16,
            retry=Retry(NoBackoff(), 0),
        )
    except (TypeError, ValueError):
        raise RuntimeError("Invalid DLQ_REDIS_URL configuration.") from None

    async def inspect_queue(
        limit: PageLimit = 20, offset: PageOffset = 0
    ) -> FailedJobsPage:
        return await read_queue_page(redis, queue_name, prefix, limit, offset)

    async with redis:
        yield StructuredTool.from_function(
            coroutine=inspect_queue,
            name="list_failed_jobs",
            description="List retained failed jobs in the configured BullMQ queue.",
        )


mcp = MCPServer("BullMQ Failed Job Inspector", lifespan=redis_lifespan)


@mcp.tool(annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
async def list_failed_jobs(
    ctx: Context[StructuredTool, object],
    limit: PageLimit = 20,
    offset: PageOffset = 0,
) -> FailedJobsPage:
    """List the configured BullMQ queue's retained failed jobs, newest first."""
    tool = ctx.request_context.lifespan_context
    return await tool.ainvoke({"limit": limit, "offset": offset})


async def read_queue_page(
    redis: Redis,
    queue_name: str,
    prefix: str,
    limit: int,
    offset: int,
) -> FailedJobsPage:
    try:
        async with asyncio.timeout(READ_DEADLINE_SECONDS):
            attempt = 0
            while True:
                try:
                    return await read_failed_jobs(
                        redis,
                        queue_name,
                        prefix,
                        limit,
                        offset,
                    )
                except (AuthenticationError, AuthorizationError, NoPermissionError):
                    raise ToolError(
                        "Redis rejected the configured credentials or queue access."
                    ) from None
                except MaxConnectionsError:
                    raise ToolError(
                        "The Redis connection pool is busy. Try again shortly."
                    ) from None
                except (RedisConnectionError, RedisTimeoutError):
                    if attempt == MAX_READ_RETRIES:
                        raise ToolError(
                            "Redis is unavailable after retrying the failed-job read."
                        ) from None
                    await asyncio.sleep(random.uniform(0, 0.1 * 2**attempt))
                    attempt += 1
    except TimeoutError:
        raise ToolError(
            "Redis failed-job read exceeded the 5-second deadline."
        ) from None
    except RedisError:
        raise ToolError("Redis rejected the failed-job read.") from None
    except ValueError:
        raise ToolError("Unexpected BullMQ job metadata.") from None


def main() -> None:
    parser = argparse.ArgumentParser(description=mcp.name)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--transport", choices=("streamable-http", "stdio"), default="streamable-http"
    )
    args = parser.parse_args()
    if args.transport == "stdio":
        mcp.run(transport="stdio")
        return
    mcp.run(
        transport="streamable-http",
        host="127.0.0.1",
        port=args.port,
        json_response=True,
        stateless_http=True,
    )


if __name__ == "__main__":
    main()
