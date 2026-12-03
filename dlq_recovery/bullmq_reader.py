from pydantic import BaseModel, ConfigDict
from redis.asyncio import Redis


class Record(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class FailedQueueJob(Record):
    job_id: str
    name: str
    failed_reason: str | None
    attempts_made: int | None
    created_at_ms: int | None
    failed_at_ms: int


class FailedJobsPage(Record):
    queue_name: str
    limit: int
    offset: int
    next_offset: int | None
    jobs: tuple[FailedQueueJob, ...]


async def read_failed_jobs(
    redis: Redis,
    queue_name: str,
    prefix: str,
    limit: int,
    offset: int,
) -> FailedJobsPage:
    queue_key = f"{prefix}:{queue_name}"
    entries = await redis.zrevrange(
        f"{queue_key}:failed",
        offset,
        offset + limit,
        withscores=True,
    )
    page = [
        (job_id.decode("utf-8") if isinstance(job_id, bytes) else str(job_id), score)
        for job_id, score in entries[:limit]
    ]
    async with redis.pipeline(transaction=False) as pipeline:
        for job_id, _ in page:
            pipeline.hmget(
                f"{queue_key}:{job_id}",
                (
                    "name",
                    "failedReason",
                    "atm",
                    "attemptsMade",
                    "timestamp",
                    "finishedOn",
                ),
            )
        records = await pipeline.execute()

    jobs = []
    for (job_id, score), (
        name,
        reason,
        attempts,
        legacy_attempts,
        created,
        finished,
    ) in zip(
        page,
        records,
        strict=True,
    ):
        failed_at_ms = int(score)

        if name is None or finished is None or int(finished) != failed_at_ms:
            continue
        attempts = attempts if attempts is not None else legacy_attempts
        jobs.append(
            FailedQueueJob(
                job_id=job_id,
                name=name,
                failed_reason=reason,
                attempts_made=int(attempts) if attempts is not None else None,
                created_at_ms=int(created) if created is not None else None,
                failed_at_ms=failed_at_ms,
            )
        )

    return FailedJobsPage(
        queue_name=queue_name,
        limit=limit,
        offset=offset,
        next_offset=offset + limit if len(entries) > limit else None,
        jobs=tuple(jobs),
    )
