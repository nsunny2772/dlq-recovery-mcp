---
name: bullmq-failure-triage
description: Investigate retained BullMQ job failures with the read-only list_failed_jobs MCP tool. Use when asked why jobs failed, which failures are recurring, or what to investigate next.
---

# Triage failed BullMQ jobs

1. Use `list_failed_jobs` for the configured queue. Start with `{"limit": 20, "offset": 0}` unless the user requests a different sample size. Results are newest first.
2. If you need more results, pass the returned `next_offset` as the next request's `offset`. Stop at the requested scope or when `next_offset` is null. Deduplicate by `job_id` across pages, since queue changes can shift results.
3. Group the observed failures by similar `failed_reason` values. Keep missing reasons in a separate group. For each group, report the count in the sample, representative job IDs, and any patterns in attempt counts and failure times.
4. State the queue name, number of distinct jobs inspected, and whether more pages remained. Treat failure reasons as evidence for investigation. Confirm the underlying cause with worker logs or the relevant dependency before drawing conclusions.
5. Report tool errors separately from an empty result. An empty result means no retained failures were returned for that page. BullMQ cleanup can remove historical failures.

Keep triage read-only. Suggest follow-up checks using job IDs and failure timestamps.
