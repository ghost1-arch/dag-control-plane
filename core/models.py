from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4
from pydantic import BaseModel, Field, model_validator


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    DEAD_LETTER = "DEAD_LETTER"
    SKIPPED = "SKIPPED"


class DAGRunStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PARTIAL_FAILED = "PARTIAL_FAILED"


class TaskDefinition(BaseModel):
    task_id: str = Field(..., min_length=1)
    handler: str = Field(..., min_length=1, description="Registered task name or import path")
    depends_on: list[str] = Field(default_factory=list)
    payload: dict[str, Any] = Field(default_factory=dict)
    max_retries: int = Field(default=3, ge=0, le=20)
    timeout_sec: int = Field(default=300, gt=0, le=86400)


class DAGDefinition(BaseModel):
    dag_id: str = Field(..., min_length=1)
    description: str = ""
    cron: str | None = Field(default=None, description="Optional cron expression")
    enabled: bool = True
    tasks: list[TaskDefinition] = Field(..., min_length=1)

    @model_validator(mode="after")
    def validate_unique_task_ids(self) -> "DAGDefinition":
        ids = [t.task_id for t in self.tasks]
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate task_id found inside DAG definition")
        id_set = set(ids)
        for task in self.tasks:
            for dep in task.depends_on:
                if dep not in id_set:
                    raise ValueError(f"Task '{task.task_id}' depends on unknown task '{dep}'")
        return self


class TaskRun(BaseModel):
    run_id: str = Field(default_factory=lambda: str(uuid4()))
    dag_id: str
    dag_run_id: str
    task_id: str
    handler: str
    status: TaskStatus = TaskStatus.PENDING
    attempt: int = 0
    max_retries: int = 3
    payload: dict[str, Any] = Field(default_factory=dict)
    result: Any = None
    error: str | None = None
    worker_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None


class DAGRun(BaseModel):
    dag_run_id: str = Field(default_factory=lambda: str(uuid4()))
    dag_id: str
    status: DAGRunStatus = DAGRunStatus.PENDING
    triggered_by: str = "manual"
    task_runs: dict[str, TaskRun] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None


class WorkerHeartbeat(BaseModel):
    worker_id: str
    hostname: str
    pid: int
    active_task_run_id: str | None = None
    queues: list[str] = Field(default_factory=list)
    last_seen: datetime = Field(default_factory=utc_now)