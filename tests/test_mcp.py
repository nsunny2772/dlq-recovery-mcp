import asyncio
import json
import os
import sys
import unittest
from contextlib import asynccontextmanager
from uuid import uuid4

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from redis.asyncio import Redis


@asynccontextmanager
async def connected_server(provider, **settings):
    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-m", "dlq_recovery.server"],
        env={"PYTHON_DOTENV_DISABLED": "1", "DLQ_PROVIDER": provider, **settings},
    )
    async with (
        asyncio.timeout(20),
        stdio_client(parameters) as (reader, writer),
        ClientSession(reader, writer) as client,
    ):
        info = await client.initialize()
        if info.server_info.name != "DLQ Recovery Inspector":
            raise AssertionError(f"Unexpected server: {info.server_info.name}")
        yield client


class ToolContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_each_provider_exposes_only_its_read_only_tool(self):
        cases = (
            (
                "bullmq",
                "list_failed_jobs",
                {
                    "DLQ_REDIS_URL": "redis://localhost",
                    "DLQ_BULLMQ_QUEUE": "test",
                },
            ),
            (
                "sidekiq",
                "list_failed_jobs",
                {
                    "DLQ_REDIS_URL": "redis://localhost",
                    "DLQ_SIDEKIQ_QUEUE": "test",
                },
            ),
            (
                "rabbitmq",
                "get_dlq_stats",
                {
                    "DLQ_RABBITMQ_API_URL": "http://localhost:15672",
                    "DLQ_RABBITMQ_QUEUE": "test",
                    "DLQ_RABBITMQ_USERNAME": "test",
                    "DLQ_RABBITMQ_PASSWORD": "test",
                },
            ),
            (
                "sqs",
                "get_dlq_stats",
                {"DLQ_SQS_QUEUE_URL": "https://example.test/test"},
            ),
            (
                "kafka-connect",
                "list_dlq_records",
                {
                    "DLQ_KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",
                    "DLQ_KAFKA_TOPIC": "test",
                },
            ),
        )
        for provider, expected_tool, settings in cases:
            with self.subTest(provider=provider):
                async with connected_server(provider, **settings) as client:
                    tools = (await client.list_tools()).tools
                    self.assertEqual([tool.name for tool in tools], [expected_tool])
                    annotations = tools[0].annotations
                    assert annotations is not None
                    self.assertTrue(annotations.read_only_hint)


@unittest.skipUnless(
    os.getenv("DLQ_TEST_REDIS_URL"),
    "Set DLQ_TEST_REDIS_URL for Redis integration tests",
)
class RedisPaginationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis_url = os.environ["DLQ_TEST_REDIS_URL"]
        self.redis = Redis.from_url(self.redis_url)
        self.addAsyncCleanup(self.redis.aclose)
        self.prefix = f"dlq-test-{uuid4().hex}"
        self.queue = "payments"

    async def test_bullmq_paginates_past_a_stale_entry(self):
        queue_key = f"{self.prefix}:{self.queue}"
        failed_key = f"{queue_key}:failed"
        newest_key = f"{queue_key}:newest"
        oldest_key = f"{queue_key}:oldest"
        self.addAsyncCleanup(self.delete_keys, failed_key, newest_key, oldest_key)
        await self.redis.zadd(
            failed_key, {"newest": 3000, "stale": 2000, "oldest": 1000}
        )
        await self.redis.hset(
            newest_key, mapping={"name": "Worker", "finishedOn": 3000}
        )
        await self.redis.hset(
            oldest_key, mapping={"name": "Worker", "finishedOn": 1000}
        )

        async with connected_server(
            "bullmq",
            DLQ_REDIS_URL=self.redis_url,
            DLQ_BULLMQ_QUEUE=self.queue,
            DLQ_BULLMQ_PREFIX=self.prefix,
        ) as client:
            await self.assert_pages(client, ["newest", None, "oldest"])
            invalid = await client.call_tool(
                "list_failed_jobs", {"limit": 0, "offset": -1}
            )
            self.assertTrue(invalid.is_error)
        self.assertEqual(await self.redis.zcard(failed_key), 3)

    async def test_sidekiq_paginates_past_another_queues_entry(self):
        key = f"{self.prefix}:dead"
        self.addAsyncCleanup(self.delete_keys, key)
        for index, queue in enumerate((self.queue, "other", self.queue)):
            await self.redis.zadd(
                key,
                {
                    json.dumps(
                        {"queue": queue, "jid": str(index), "class": "Worker"}
                    ): 3000 - index,
                },
            )

        async with connected_server(
            "sidekiq",
            DLQ_REDIS_URL=self.redis_url,
            DLQ_SIDEKIQ_QUEUE=self.queue,
            DLQ_SIDEKIQ_DEAD_KEY=key,
        ) as client:
            await self.assert_pages(client, ["0", None, "2"])
        self.assertEqual(await self.redis.zcard(key), 3)

    async def delete_keys(self, *keys):
        await self.redis.delete(*keys)

    async def assert_pages(self, client, expected_jobs):
        offset = 0
        for index, job_id in enumerate(expected_jobs, start=1):
            response = await client.call_tool(
                "list_failed_jobs", {"limit": 1, "offset": offset}
            )
            self.assertFalse(response.is_error, response)
            page = response.structured_content
            assert page is not None
            self.assertEqual(
                [job["job_id"] for job in page["jobs"]], [job_id] if job_id else []
            )
            offset = page["next_offset"]
            self.assertEqual(offset, index if index < len(expected_jobs) else None)


class KafkaPaginationTests(unittest.IsolatedAsyncioTestCase):
    async def test_continuation_does_not_commit_offsets(self):
        try:
            from confluent_kafka import Consumer, Producer, TopicPartition
        except ImportError:
            self.skipTest("Install the kafka extra for Kafka integration tests.")
            return

        producer = Producer({"test.mock.num.brokers": 1})
        topic = "payments-dlq"
        for offset in (10, 11):
            producer.produce(
                topic,
                partition=0,
                value=b"internal body",
                headers={
                    "__connect.errors.topic": "payments",
                    "__connect.errors.offset": str(offset),
                },
            )
        self.assertEqual(producer.flush(5), 0)
        brokers = producer.list_topics(timeout=3).brokers.values()
        bootstrap = ",".join(f"{broker.host}:{broker.port}" for broker in brokers)

        async with connected_server(
            "kafka-connect",
            DLQ_KAFKA_BOOTSTRAP_SERVERS=bootstrap,
            DLQ_KAFKA_TOPIC=topic,
            DLQ_KAFKA_CONFIG="{}",
        ) as client:
            first = await client.call_tool(
                "list_dlq_records", {"partition": 0, "limit": 1}
            )
            self.assertFalse(first.is_error, first)
            assert first.structured_content is not None
            self.assertEqual(
                first.structured_content["records"][0]["source_offset"], 10
            )
            self.assertNotIn("internal body", str(first))
            next_offset = first.structured_content["next_offset"]
            self.assertEqual(next_offset, 1)
            last = await client.call_tool(
                "list_dlq_records", {"partition": 0, "offset": next_offset}
            )
            self.assertFalse(last.is_error, last)
            assert last.structured_content is not None
            self.assertEqual(last.structured_content["records"][0]["source_offset"], 11)
            self.assertIsNone(last.structured_content["next_offset"])
            invalid = await client.call_tool(
                "list_dlq_records", {"partition": 0, "offset": 3}
            )
            self.assertTrue(invalid.is_error)
            self.assertIn("outside the retained range", str(invalid.content))

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": "dlq-recovery-mcp-inspector",
                "enable.auto.commit": False,
            }
        )
        try:
            offsets = consumer.committed([TopicPartition(topic, 0)], timeout=3)
            self.assertLess(offsets[0].offset, 0)
        finally:
            consumer.close()
