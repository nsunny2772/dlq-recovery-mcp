import importlib.util
import os
import unittest
from unittest.mock import patch

import httpx

from dlq_recovery.adapters.rabbitmq import read_rabbitmq_stats
from dlq_recovery.adapters.sqs import read_sqs_stats


class RabbitMQTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_reads_queue_statistics(self):
        def respond(request):
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.url.raw_path, b"/api/queues/%2F/payments-dlq")
            self.assertEqual(request.headers["Authorization"], "Basic dGVzdDp0ZXN0")
            return httpx.Response(
                200, json={"messages_ready": 7, "messages_unacknowledged": 2}
            )

        client = httpx.AsyncClient(transport=httpx.MockTransport(respond))

        # Apply auth to the fixture client just as the adapter would for a real request.
        def create_client(*, auth, timeout):
            self.assertEqual(timeout, 4.0)
            client.auth = auth
            return client

        with (
            patch.dict(
                os.environ,
                {
                    "DLQ_RABBITMQ_API_URL": "http://localhost:15672",
                    "DLQ_RABBITMQ_QUEUE": "payments-dlq",
                    "DLQ_RABBITMQ_USERNAME": "test",
                    "DLQ_RABBITMQ_PASSWORD": "test",
                    "DLQ_RABBITMQ_VHOST": "/",
                },
            ),
            patch(
                "dlq_recovery.adapters.rabbitmq.httpx.AsyncClient",
                side_effect=create_client,
            ),
        ):
            stats = await read_rabbitmq_stats()
        self.assertEqual(
            (stats.ready, stats.in_flight, stats.approximate), (7, 2, False)
        )


@unittest.skipUnless(
    importlib.util.find_spec("boto3"), "Install the sqs extra for SQS SDK tests"
)
class SQSTests(unittest.TestCase):
    def test_only_requests_queue_attributes(self):
        import boto3
        from botocore.stub import Stubber

        url = "https://sqs.ap-south-1.amazonaws.com/123456789012/payments-dlq"
        attributes = {
            "ApproximateNumberOfMessages": "5",
            "ApproximateNumberOfMessagesNotVisible": "2",
            "ApproximateNumberOfMessagesDelayed": "1",
        }
        client = boto3.client(
            "sqs",
            region_name="ap-south-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        self.addCleanup(client.close)
        with (
            Stubber(client) as stub,
            patch("boto3.client", return_value=client) as create_client,
            patch.dict(os.environ, {"DLQ_SQS_QUEUE_URL": url}),
        ):
            stub.add_response(
                "get_queue_attributes",
                {"Attributes": attributes},
                {"QueueUrl": url, "AttributeNames": list(attributes)},
            )
            stats = read_sqs_stats()
            stub.assert_no_pending_responses()
        create_client.assert_called_once()
        self.assertEqual(create_client.call_args.args, ("sqs",))
        self.assertEqual(
            (
                stats.queue_name,
                stats.ready,
                stats.in_flight,
                stats.delayed,
                stats.approximate,
            ),
            ("payments-dlq", 5, 2, 1, True),
        )
