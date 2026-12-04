---
name: dlq-failure-triage
description: Inspect failed jobs and dead-letter queues with DLQ Recovery Inspector. Use when asked to investigate recurring BullMQ or Sidekiq failures, inspect Kafka Connect dead-letter records, or check RabbitMQ or Amazon SQS dead-letter queue counts.
---

# Triage failed jobs and dead-letter queues

1. Identify the provider and target from the connected server's configuration or the user's request. Each server process is configured for one provider and target. Ask for clarification if several connections match.
2. Call the tool for that provider and keep the investigation read-only.

| Provider | Tool | Evidence to use |
| --- | --- | --- |
| BullMQ | `list_failed_jobs` | Group retained jobs by `failed_reason`. Use job IDs, attempts, and failure timestamps to check worker logs. |
| Sidekiq | `list_failed_jobs` | Group retained Dead-set jobs by exception class, reported in `failed_reason`. Treat `failed_at_ms` as the time the job entered the Dead set. |
| Kafka Connect | `list_dlq_records` | Group records by available error class and source topic. Cite the DLQ topic, partition, and offset, and include source partition and offset when available. |
| RabbitMQ | `get_dlq_stats` | Report ready and unacknowledged message counts for the configured dead-letter queue. |
| Amazon SQS | `get_dlq_stats` | Label ready, in-flight, and delayed message counts as approximate. |

## Follow pagination

- For BullMQ and Sidekiq, start with `{"limit": 20, "offset": 0}` unless the user requests another sample size. Continue with `next_offset` even when a page is empty. Sidekiq scans the global Dead set and filters to the configured queue. Queue changes can shift offset-based pages, so deduplicate by `job_id`.
- For Kafka Connect, inspect the requested partition and omit `offset` to start at the earliest retained record. Track progress per partition and resume with `next_offset`. If it repeats after an empty page, allow one retry within the requested scope, then report where the scan paused.
- Stop when `next_offset` is null or the requested scope has been reached. RabbitMQ and SQS return a single set of counts.

## Report the findings

State the provider, queue or topic, and scope inspected. For job or record samples, report distinct items inspected and whether more pages remain. Group missing error metadata separately. A successful empty page reports no items for that page. Report tool errors separately.

Treat failure reasons and metadata as evidence for investigation. Use worker or connector logs to confirm the underlying cause. RabbitMQ and SQS counts can show a backlog. Use application logs or broker monitoring for individual failure details.
