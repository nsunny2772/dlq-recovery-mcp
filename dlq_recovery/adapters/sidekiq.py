import json

from redis.asyncio import Redis

from ..models import FailedJobsPage, FailedQueueJob


async def read_sidekiq_failures(
    redis: Redis, queue_name: str, key: str, limit: int, offset: int
) -> FailedJobsPage:
    entries = await redis.zrevrange(key, offset, offset + limit, withscores=True)
    jobs = []
    for raw, score in entries[:limit]:
        if not isinstance(raw, (str, bytes, bytearray)):
            raise TypeError("Expected a JSON string in the Sidekiq Dead set.")
        job = json.loads(raw)
        if job.get("queue") != queue_name:
            continue
        retries = job.get("retry_count")
        created = job.get("created_at")
        jobs.append(
            FailedQueueJob(
                job_id=job["jid"],
                name=job.get("wrapped") or job["class"],
                failed_reason=job.get("error_class"),
                attempts_made=retries + 1 if isinstance(retries, int) else None,
                created_at_ms=int(
                    created * 1000 if created < 100_000_000_000 else created
                )
                if isinstance(created, (int, float))
                else None,
                failed_at_ms=int(score * 1000),
            )
        )
    return FailedJobsPage(
        queue_name=queue_name,
        limit=limit,
        offset=offset,
        next_offset=offset + limit if len(entries) > limit else None,
        jobs=tuple(jobs),
    )
