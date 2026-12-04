import os
from urllib.parse import quote

import httpx
from mcp.server.mcpserver.exceptions import ToolError

from ..config import required_env
from ..models import QueueStats


async def read_rabbitmq_stats() -> QueueStats:
    """Get RabbitMQ DLQ counts without fetching or requeueing messages."""
    base_url = required_env("DLQ_RABBITMQ_API_URL").rstrip("/")
    queue = required_env("DLQ_RABBITMQ_QUEUE")
    vhost = os.environ.get("DLQ_RABBITMQ_VHOST", "/")
    credentials = (
        required_env("DLQ_RABBITMQ_USERNAME"),
        required_env("DLQ_RABBITMQ_PASSWORD"),
    )
    url = f"{base_url}/api/queues/{quote(vhost, safe='')}/{quote(queue, safe='')}"
    try:
        async with httpx.AsyncClient(auth=credentials, timeout=4.0) as client:
            response = await client.get(url)
            response.raise_for_status()
        data = response.json()
        return QueueStats(
            queue_name=queue,
            ready=data["messages_ready"],
            in_flight=data["messages_unacknowledged"],
            approximate=False,
        )
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        raise ToolError(
            "RabbitMQ queue statistics are unavailable. Check management API access."
        ) from None
