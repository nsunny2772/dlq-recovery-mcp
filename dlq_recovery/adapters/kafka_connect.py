import json
import os
from time import monotonic

from mcp.server.mcpserver.exceptions import ToolError

from ..config import required_env
from ..models import KafkaFailure, KafkaFailuresPage


def read_kafka_failures(
    partition: int, offset: int | None, limit: int
) -> KafkaFailuresPage:
    try:
        from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
    except ImportError:
        raise ToolError(
            "Install dlq-recovery-mcp[kafka] to use Kafka Connect."
        ) from None

    topic = required_env("DLQ_KAFKA_TOPIC")
    try:
        settings = json.loads(os.environ.get("DLQ_KAFKA_CONFIG", "{}"))
        if not isinstance(settings, dict):
            raise ToolError("Kafka client configuration must be a JSON object.")
        settings.update(
            {
                "bootstrap.servers": required_env("DLQ_KAFKA_BOOTSTRAP_SERVERS"),
                "group.id": "dlq-recovery-mcp-inspector",
                "enable.auto.commit": False,
                "allow.auto.create.topics": False,
                "enable.partition.eof": True,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "error",
            }
        )
        consumer = Consumer(settings)
        try:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=3
            )
            position = low if offset is None else offset
            if position < low or position > high:
                raise ToolError(
                    f"Offset is outside the retained range [{low}, {high}]."
                )
            records = []
            if position < high:
                consumer.assign([TopicPartition(topic, partition, position)])
                deadline = monotonic() + 3
                while position < high and len(records) < limit:
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        break
                    message = consumer.poll(remaining)
                    if message is None:
                        break
                    error = message.error()
                    message_offset = message.offset()
                    if error:
                        if error.code() == KafkaError._PARTITION_EOF:
                            if message_offset is not None:
                                position = min(high, max(position, message_offset))
                            break
                        raise KafkaException(error)
                    if message_offset is None:
                        raise ToolError(
                            "Kafka returned a DLQ record without an offset."
                        )
                    if message_offset >= high:
                        position = high
                        break
                    position = message_offset + 1
                    headers = dict(message.headers() or [])
                    context = "__connect.errors."
                    timestamp = message.timestamp()[1]
                    records.append(
                        KafkaFailure(
                            offset=message_offset,
                            timestamp_ms=timestamp
                            if timestamp is not None and timestamp >= 0
                            else None,
                            error_class=_header(
                                headers, context + "exception.class.name"
                            ),
                            source_topic=_header(headers, context + "topic"),
                            source_partition=_header_int(
                                headers, context + "partition"
                            ),
                            source_offset=_header_int(headers, context + "offset"),
                        )
                    )
        finally:
            consumer.close()
    except (KafkaException, ValueError, TypeError):
        raise ToolError(
            "Kafka DLQ records are unavailable. Check the connection, topic, and partition."
        ) from None
    return KafkaFailuresPage(
        topic=topic,
        partition=partition,
        next_offset=position if position < high else None,
        records=records,
    )


def _header(headers: dict[str, str | bytes | None], name: str) -> str | None:
    value = headers.get(name)
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value


def _header_int(headers: dict[str, str | bytes | None], name: str) -> int | None:
    try:
        return int(_header(headers, name) or "")
    except ValueError:
        return None
