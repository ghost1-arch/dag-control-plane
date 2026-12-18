import json
import time
from typing import Any
import redis
from core.config import get_redis_client, get_settings
from core.models import DAGDefinition, DAGRun, TaskRun, TaskStatus, WorkerHeartbeat


class RedisBroker:
    def __init__(self, client: redis.Redis | None = None) -> None:
        self.client = client or get_redis_client()
        self.settings = get_settings()

    @property
    def dlq_key(self) -> str:
        return self.settings.dead_letter_queue

    @staticmethod
    def _dag_def_key(dag_id: str) -> str:
        return f"dag:def:{dag_id}"

    @staticmethod
    def _dag_index_key() -> str:
        return "dag:defs:index"

    @staticmethod
    def _dag_run_key(dag_run_id: str) -> str:
        return f"dag:run:{dag_run_id}"

    @staticmethod
    def _dag_runs_by_dag_key(dag_id: str) -> str:
        return f"dag:runs:{dag_id}"

    @staticmethod
    def _task_run_key(run_id: str) -> str:
        return f"task:run:{run_id}"

    @staticmethod
    def _retry_zset_key() -> str:
        return "dag:queue:retries"

    @staticmethod
    def _worker_key(worker_id: str) -> str:
        return f"worker:heartbeat:{worker_id}"

    def save_dag_definition(self, dag: DAGDefinition) -> None:
        pipe = self.client.pipeline()
        pipe.set(self._dag_def_key(dag.dag_id), dag.model_dump_json())
        pipe.sadd(self._dag_index_key(), dag.dag_id)
        pipe.execute()

    def get_dag_definition(self, dag_id: str) -> DAGDefinition | None:
        raw = self.client.get(self._dag_def_key(dag_id))
        return DAGDefinition.model_validate_json(raw) if raw else None

    def list_dag_definitions(self) -> list[DAGDefinition]:
        dag_ids = sorted(self.client.smembers(self._dag_index_key()))
        dags: list[DAGDefinition] = []
        for dag_id in dag_ids:
            dag = self.get_dag_definition(dag_id)
            if dag is not None:
                dags.append(dag)
        return dags

    def list_dags(self) -> list[DAGDefinition]:
        return self.list_dag_definitions()

    def save_dag_run(self, dag_run: DAGRun) -> None:
        pipe = self.client.pipeline()
        pipe.set(self._dag_run_key(dag_run.dag_run_id), dag_run.model_dump_json())
        pipe.lpush(self._dag_runs_by_dag_key(dag_run.dag_id), dag_run.dag_run_id)
        for task_run in dag_run.task_runs.values():
            pipe.set(self._task_run_key(task_run.run_id), task_run.model_dump_json())
        pipe.execute()

    def get_dag_run(self, dag_run_id: str) -> DAGRun | None:
        raw = self.client.get(self._dag_run_key(dag_run_id))
        return DAGRun.model_validate_json(raw) if raw else None

    def update_task_run(self, task_run: TaskRun) -> None:
        self.client.set(self._task_run_key(task_run.run_id), task_run.model_dump_json())
        dag_run = self.get_dag_run(task_run.dag_run_id)
        if dag_run is not None:
            dag_run.task_runs[task_run.task_id] = task_run
            self.client.set(self._dag_run_key(dag_run.dag_run_id), dag_run.model_dump_json())

    def get_task_run(self, run_id: str) -> TaskRun | None:
        raw = self.client.get(self._task_run_key(run_id))
        return TaskRun.model_validate_json(raw) if raw else None

    def enqueue_task(self, task_run: TaskRun, queue: str | None = None) -> None:
        target_queue = queue or self.settings.default_queue
        task_run.status = TaskStatus.QUEUED
        self.update_task_run(task_run)
        message = json.dumps({"run_id": task_run.run_id, "queue": target_queue})
        self.client.rpush(target_queue, message)

    def dequeue_task(self, queues: list[str] | None = None, timeout: int | None = None) -> dict[str, Any] | None:
        target_queues = queues or [self.settings.default_queue]
        poll_timeout = timeout if timeout is not None else self.settings.worker_poll_timeout_sec
        item = self.client.blpop(target_queues, timeout=poll_timeout)
        if item is None:
            return None
        _, payload = item
        return json.loads(payload)

    def schedule_retry(self, task_run: TaskRun, delay_sec: float, queue: str | None = None) -> None:
        target_queue = queue or self.settings.default_queue
        task_run.status = TaskStatus.RETRYING
        self.update_task_run(task_run)
        execute_at = time.time() + max(0.0, delay_sec)
        entry = json.dumps({"run_id": task_run.run_id, "queue": target_queue})
        self.client.zadd(self._retry_zset_key(), {entry: execute_at})

    def promote_due_retries(self, now_ts: float | None = None) -> int:
        cutoff = now_ts if now_ts is not None else time.time()
        due_entries = self.client.zrangebyscore(self._retry_zset_key(), "-inf", cutoff)
        promoted = 0
        for entry in due_entries:
            removed = self.client.zrem(self._retry_zset_key(), entry)
            if removed:
                data = json.loads(entry)
                task_run = self.get_task_run(data["run_id"])
                if task_run is not None:
                    self.enqueue_task(task_run, queue=data.get("queue"))
                    promoted += 1
        return promoted

    def push_dead_letter(self, task_run: TaskRun) -> None:
        task_run.status = TaskStatus.DEAD_LETTER
        self.update_task_run(task_run)
        self.client.rpush(self.settings.dead_letter_queue, task_run.model_dump_json())

    def send_heartbeat(self, heartbeat: WorkerHeartbeat) -> None:
        key = self._worker_key(heartbeat.worker_id)
        self.client.setex(key, self.settings.worker_heartbeat_ttl_sec, heartbeat.model_dump_json())

    def list_workers(self) -> list[WorkerHeartbeat]:
        workers: list[WorkerHeartbeat] = []
        for key in self.client.scan_iter(match="worker:heartbeat:*"):
            raw = self.client.get(key)
            if raw:
                workers.append(WorkerHeartbeat.model_validate_json(raw))
        return workers