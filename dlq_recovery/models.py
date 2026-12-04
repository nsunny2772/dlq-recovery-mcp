from pydantic import BaseModel, ConfigDict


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


class QueueStats(BaseModel):
    queue_name: str
    ready: int
    in_flight: int
    delayed: int | None = None
    approximate: bool


class KafkaFailure(BaseModel):
    offset: int
    timestamp_ms: int | None
    error_class: str | None
    source_topic: str | None
    source_partition: int | None
    source_offset: int | None


class KafkaFailuresPage(BaseModel):
    topic: str
    partition: int
    next_offset: int | None
    records: list[KafkaFailure]
