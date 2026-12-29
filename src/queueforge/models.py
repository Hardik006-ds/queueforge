"""The shape of a job: what callers may send, and what they get back."""

import json
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class JobStatus(StrEnum):
    WAITING = "waiting"
    DELAYED = "delayed"
    PROCESSING = "processing"
    DONE = "done"
    RETRYING = "retrying"
    DEAD = "dead"


class JobCreate(BaseModel):
    """The body of POST /jobs."""

    # Reject unknown fields, so a typo like "max_attempt" is an error, not silently ignored.
    # Reject NaN and Infinity in number fields, because they are not valid JSON.
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    type: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    max_attempts: int | None = Field(default=None, ge=1, le=20)
    # The limit of 30 days catches mistakes, such as sending milliseconds
    delay_seconds: float | None = Field(default=None, ge=0, le=30 * 24 * 60 * 60)
    # Send the same key again to get the first job back instead of creating a duplicate
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200)

    @field_validator("payload")
    @classmethod
    def payload_must_be_valid_json(cls, payload: dict[str, Any]) -> dict[str, Any]:
        # Python's JSON parser lets through NaN and broken Unicode. Catch them here,
        # or we would save a job that we cannot send back correctly.
        try:
            json.dumps(payload, allow_nan=False, ensure_ascii=False).encode("utf-8")
        except ValueError:
            raise ValueError("payload must be valid JSON (no NaN, Infinity or broken Unicode)")
        return payload


class Job(BaseModel):
    """A stored job. Times are unix timestamps in seconds."""

    id: str
    type: str
    payload: dict[str, Any]
    status: JobStatus
    # How many times the job has failed so far
    attempts: int
    max_attempts: int
    last_error: str | None
    # Whatever the handler returned. None until the job is done.
    result: Any = None
    created_at: float
    updated_at: float
    run_at: float | None


class DeadJobs(BaseModel):
    """One page of the dead letter list."""

    # How many dead jobs exist in all, not just on this page
    total: int
    jobs: list[Job]


class Stats(BaseModel):
    """How many jobs are in each state right now."""

    waiting: int
    # Includes failed jobs that are waiting for a retry
    delayed: int
    processing: int
    # Successful runs since the start. The others are current list sizes.
    done: int
    dead: int
    active_leases: int
