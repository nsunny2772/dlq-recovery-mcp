from contextlib import closing

from mcp.server.mcpserver.exceptions import ToolError

from ..config import required_env
from ..models import QueueStats


def read_sqs_stats() -> QueueStats:
    try:
        import boto3
        from botocore.config import Config
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:
        raise ToolError("Install dlq-recovery-mcp[sqs] to use Amazon SQS.") from None

    queue_url = required_env("DLQ_SQS_QUEUE_URL")
    attributes = (
        "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesNotVisible",
        "ApproximateNumberOfMessagesDelayed",
    )
    try:
        client_config = Config(
            connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 1}
        )
        with closing(boto3.client("sqs", config=client_config)) as client:
            data = client.get_queue_attributes(
                QueueUrl=queue_url, AttributeNames=list(attributes)
            )["Attributes"]
        ready, in_flight, delayed = (int(data[key]) for key in attributes)
        return QueueStats(
            queue_name=queue_url.rstrip("/").rsplit("/", 1)[-1],
            ready=ready,
            in_flight=in_flight,
            delayed=delayed,
            approximate=True,
        )
    except (BotoCoreError, ClientError, KeyError, ValueError):
        raise ToolError(
            "SQS queue statistics are unavailable. Check AWS credentials, region, and queue access."
        ) from None
