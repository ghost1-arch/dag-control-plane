import time
from datetime import datetime, timezone
from croniter import croniter
from core.broker import RedisBroker
from core.dag_engine import build_dag_run, get_ready_tasks


class CronScheduler:
    def __init__(self, poll_interval_sec: float = 5.0):
        self.broker = RedisBroker()
        self.poll_interval_sec = poll_interval_sec
        self.running = False

    def _minute_bucket(self, dt: datetime) -> str:
        return dt.strftime("%Y%m%d%H%M")

    def tick(self, now: datetime | None = None) -> list[str]:
        now = now or datetime.now(timezone.utc)
        triggered_runs: list[str] = []

        for dag in self.broker.list_dags():
            if not dag.enabled or not dag.cron:
                continue
            if not croniter.is_valid(dag.cron):
                print(f"[Scheduler] Invalid cron for {dag.dag_id}: {dag.cron}")
                continue

            if croniter.match(dag.cron, now):
                bucket = self._minute_bucket(now)
                lock_key = f"dagcp:cron_lock:{dag.dag_id}:{bucket}"
                acquired = self.broker.client.set(lock_key, "1", nx=True, ex=120)
                if not acquired:
                    continue

                dag_run = build_dag_run(dag, trigger_type="cron")
                self.broker.save_dag_run(dag_run)
                for task_run in get_ready_tasks(dag, dag_run):
                    self.broker.enqueue_task(task_run)

                print(f"[Scheduler] Cron triggered {dag.dag_id} -> {dag_run.dag_run_id}")
                triggered_runs.append(dag_run.dag_run_id)

        return triggered_runs

    def start(self):
        self.running = True
        print("CronScheduler started.")
        while self.running:
            try:
                self.tick()
                time.sleep(self.poll_interval_sec)
            except KeyboardInterrupt:
                self.stop()
            except Exception as exc:
                print(f"[Scheduler] Loop error: {exc}")
                time.sleep(2)

    def stop(self):
        self.running = False
        print("CronScheduler stopped.")


if __name__ == "__main__":
    CronScheduler().start()