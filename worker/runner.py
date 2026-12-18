from concurrent.futures import Future, ThreadPoolExecutor
import os
from pathlib import Path
import socket
import sys
import threading
import time

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from core.broker import RedisBroker
from core.config import get_settings
from core.dag_engine import get_ready_tasks
from core.hardware import detect_host_policy
from core.models import DAGRunStatus, TaskStatus, WorkerHeartbeat, utc_now
from core.retry import get_retry_delay
from worker.tasks import get_task


class Worker:
    def __init__(
        self,
        worker_id: str | None = None,
        queues: list[str] | None = None,
        max_concurrency: int | None = None,
        poll_interval_sec: float | None = None,
    ):
        self.settings = get_settings()
        self.broker = RedisBroker()
        self.host_policy = detect_host_policy()
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
        self.queues = queues or [self.settings.default_queue]

        env_concurrency = os.getenv("WORKER_MAX_CONCURRENCY")
        if max_concurrency is not None:
            self.max_concurrency = max(1, int(max_concurrency))
        elif env_concurrency:
            self.max_concurrency = max(1, int(env_concurrency))
        else:
            self.max_concurrency = self.host_policy.max_concurrency

        self.poll_interval_sec = (
            poll_interval_sec
            if poll_interval_sec is not None
            else self.host_policy.poll_interval_sec
        )
        self.running = False
        self._state_lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = None
        self._active_futures: list[Future] = []

    def beat(self, active_run_id: str | None = None):
        hb = WorkerHeartbeat(
            worker_id=self.worker_id,
            hostname=socket.gethostname(),
            pid=os.getpid(),
            active_task_run_id=active_run_id,
            queues=self.queues,
            last_seen=utc_now(),
        )
        self.broker.send_heartbeat(hb)

    def _get_depends_on(self, task_run, dag=None) -> list[str]:
        dag_def = dag or self.broker.get_dag_definition(task_run.dag_id)
        if not dag_def:
            return []
        for task_spec in getattr(dag_def, "tasks", []):
            if task_spec.task_id == task_run.task_id:
                return list(getattr(task_spec, "depends_on", []) or [])
        return []

    def _build_context(self, task_run, dag=None) -> dict:
        upstream: dict = {}
        dag_run = self.broker.get_dag_run(task_run.dag_run_id)
        if dag_run:
            for dep_id in self._get_depends_on(task_run, dag=dag):
                dep_run = dag_run.task_runs.get(dep_id)
                if dep_run and dep_run.result is not None:
                    upstream[dep_id] = dep_run.result
        return {
            "upstream": upstream,
            "attempt": task_run.attempt,
            "dag_run_id": task_run.dag_run_id,
            "task_id": task_run.task_id,
        }

    def _advance_dag_run(self, task_run):
        with self._state_lock:
            dag = self.broker.get_dag_definition(task_run.dag_id)
            dag_run = self.broker.get_dag_run(task_run.dag_run_id)
            if not dag or not dag_run:
                return

            dag_run.task_runs[task_run.task_id] = task_run
            ready = get_ready_tasks(dag, dag_run)
            for next_task in ready:
                self.broker.enqueue_task(next_task)

            statuses = [tr.status for tr in dag_run.task_runs.values()]
            if all(s == TaskStatus.SUCCESS for s in statuses):
                dag_run.status = DAGRunStatus.SUCCESS
                dag_run.finished_at = utc_now()
            elif any(s in (TaskStatus.FAILED, TaskStatus.DEAD_LETTER) for s in statuses) and not any(
                s in (TaskStatus.PENDING, TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.RETRYING)
                for s in statuses
            ):
                dag_run.status = DAGRunStatus.PARTIAL_FAILED
                dag_run.finished_at = utc_now()

            self.broker.client.set(
                self.broker._dag_run_key(dag_run.dag_run_id),
                dag_run.model_dump_json(),
            )

    def _execute_job(self, run_id: str, queue: str):
        task_run = self.broker.get_task_run(run_id)
        if not task_run:
            return

        self.beat(active_run_id=run_id)
        task_run.status = TaskStatus.RUNNING
        task_run.started_at = utc_now()
        task_run.worker_id = self.worker_id
        self.broker.update_task_run(task_run)

        try:
            dag = self.broker.get_dag_definition(task_run.dag_id)
            handler = get_task(task_run.handler)
            context = self._build_context(task_run, dag=dag)
            result = handler(task_run.payload, context)
            task_run.status = TaskStatus.SUCCESS
            task_run.result = result
            task_run.error = None
            task_run.finished_at = utc_now()
            self.broker.update_task_run(task_run)
            self._advance_dag_run(task_run)
        except Exception as exc:
            task_run.error = str(exc)
            task_run.attempt += 1
            if task_run.attempt <= task_run.max_retries:
                delay = get_retry_delay(
                    task_run.attempt - 1,
                    base_delay=self.settings.retry_base_delay_sec,
                    max_delay=self.settings.retry_max_delay_sec,
                )
                self.broker.schedule_retry(task_run, delay_sec=delay, queue=queue)
            else:
                task_run.finished_at = utc_now()
                self.broker.push_dead_letter(task_run)
                self._advance_dag_run(task_run)
        finally:
            self.beat(active_run_id=None)

    def _active_slot_count(self) -> int:
        self._active_futures = [f for f in self._active_futures if not f.done()]
        return len(self._active_futures)

    def run_once(self) -> bool:
        self.broker.promote_due_retries()
        self.beat()

        if self._active_slot_count() >= self.max_concurrency:
            return False

        job = self.broker.dequeue_task(queues=self.queues)
        if not job:
            return False

        run_id = job["run_id"]
        queue = job.get("queue", self.settings.default_queue)

        if self._executor and self.max_concurrency > 1:
            future = self._executor.submit(self._execute_job, run_id, queue)
            self._active_futures.append(future)
        else:
            self._execute_job(run_id, queue)

        return True

    def start(self):
        self.running = True
        self._active_futures = []
        self._executor = (
            ThreadPoolExecutor(max_workers=self.max_concurrency, thread_name_prefix="dag-worker")
            if self.max_concurrency > 1
            else None
        )
        print(
            f"Worker started: {self.worker_id} on queues {self.queues} | "
            f"tier={self.host_policy.tier} concurrency={self.max_concurrency} "
            f"poll={self.poll_interval_sec}s"
        )
        try:
            while self.running:
                try:
                    did_work = self.run_once()
                    if not did_work:
                        time.sleep(self.poll_interval_sec)
                except KeyboardInterrupt:
                    self.stop()
                except Exception as exc:
                    print(f"Worker loop error: {exc}")
                    time.sleep(self.poll_interval_sec)
        finally:
            self.stop()

    def stop(self):
        if not self.running and self._executor is None:
            return
        self.running = False
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None
        self._active_futures = []
        print(f"Worker stopped: {self.worker_id}")


if __name__ == "__main__":
    Worker().start()