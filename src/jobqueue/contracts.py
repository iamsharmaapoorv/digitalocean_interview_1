from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Optional

from croniter import croniter
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from .handlers import HANDLER_NAMES


ECHO_DEMO = {"handler": "echo", "payload": {"message": "Hello from DigitalOcean"}}
CRON_DEMO = "*/5 * * * *"
SCHEDULE_DEMO = {"cron": CRON_DEMO, "job": {"handler": "echo", "payload": {"source": "cron"}}}
JOB_EXAMPLES = {
    "echo": {"summary": "Echo a message (start here)",
             "value": ECHO_DEMO},
    "sleep": {"summary": "Run a short background job",
              "value": {"handler": "sleep", "payload": {"seconds": 0.25}}},
}
SCHEDULE_EXAMPLES = {
    "everyFiveMinutes": {"summary": "Echo a message every five minutes (UTC)",
                         "value": SCHEDULE_DEMO},
}


class JobSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False,
                              json_schema_extra={"example": ECHO_DEMO, "examples": [ECHO_DEMO]})
    handler: str = Field(max_length=64, examples=["echo"], json_schema_extra={"enum": sorted(HANDLER_NAMES)})
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=0, le=9)
    max_retries: int = Field(default=3, ge=0, le=12)
    timeout_seconds: float = Field(default=30, gt=0, le=900)
    backoff_base: float = Field(default=1, ge=0, le=3600)
    backoff_cap: float = Field(default=60, ge=0, le=86400)
    run_at: Optional[AwareDatetime] = None

    @field_validator("handler")
    @classmethod
    def known_handler(cls, value):
        if value not in HANDLER_NAMES:
            raise ValueError("unknown handler; choose one of: " + ", ".join(sorted(HANDLER_NAMES)))
        return value

    @field_validator("payload")
    @classmethod
    def bounded_payload(cls, value):
        if len(json.dumps(value, separators=(",", ":"), allow_nan=False).encode()) > 32768:
            raise ValueError("payload exceeds 32 KiB")
        return value

    @field_validator("run_at")
    @classmethod
    def normalize_time(cls, value):
        return value.astimezone(timezone.utc) if value else value

    @model_validator(mode="after")
    def valid_backoff(self):
        if self.backoff_cap < self.backoff_base:
            raise ValueError("backoff_cap must be >= backoff_base")
        return self


class ScheduleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid",
                              json_schema_extra={"example": SCHEDULE_DEMO, "examples": [SCHEDULE_DEMO]})
    cron: str = Field(max_length=100, examples=[CRON_DEMO], description="Five UTC fields: minute hour day month weekday.")
    job: JobSpec

    @field_validator("cron")
    @classmethod
    def five_field_utc(cls, value):
        if len(value.split()) != 5 or not croniter.is_valid(value):
            raise ValueError(f"expected a five-field UTC cron expression, e.g. '{CRON_DEMO}' for every five minutes")
        try:
            croniter(value, datetime.now(timezone.utc)).get_next(datetime)
        except (ValueError, OverflowError) as exc:
            raise ValueError("no reachable next cron occurrence") from exc
        return value

    @model_validator(mode="after")
    def schedule_owns_time(self):
        if self.job.run_at is not None:
            raise ValueError("the cron schedule defines run_at")
        return self
