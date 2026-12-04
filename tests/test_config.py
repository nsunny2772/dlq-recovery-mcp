import os
import unittest
from unittest.mock import patch

from dlq_recovery.config import (
    BACKEND_REQUIRED_ENV,
    selected_backend,
    validate_backend_environment,
)


class ConfigurationTests(unittest.TestCase):
    def test_provider_is_required_and_must_be_supported(self):
        for value, message in (
            ("", "Set DLQ_PROVIDER explicitly"),
            ("unknown", "Invalid DLQ_PROVIDER"),
        ):
            with (
                self.subTest(value=value),
                patch.dict(os.environ, {"DLQ_PROVIDER": value}, clear=True),
                self.assertRaisesRegex(SystemExit, message),
            ):
                selected_backend()

    def test_provider_names_and_aliases(self):
        for value, expected in (
            (" bullMQ ", "bullmq"),
            ("bullm", "bullmq"),
            ("Kafka", "kafka-connect"),
            ("Sidekiq", "sidekiq"),
        ):
            with (
                self.subTest(value=value),
                patch.dict(os.environ, {"DLQ_PROVIDER": value}, clear=True),
            ):
                self.assertEqual(selected_backend(), expected)

    def test_missing_settings_names_all_required_variables(self):
        for provider, variables in BACKEND_REQUIRED_ENV.items():
            with (
                self.subTest(provider=provider),
                patch.dict(os.environ, {name: " " for name in variables}, clear=True),
                self.assertRaises(SystemExit) as error,
            ):
                validate_backend_environment(provider)
            self.assertEqual(
                str(error.exception),
                f"Missing configuration for {provider}: {', '.join(variables)}.",
            )
