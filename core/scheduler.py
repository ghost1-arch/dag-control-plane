from datetime import datetime, timezone
import time
from croniter import croniter
from core.broker import RedisBroker
from core.dag_engine import build_dag_run, get_ready_tasks
from core.hardware import detect_host_policy


def _iter_dags(broker: RedisBroker):
    if hasattr(broker, "list_dags"):
        return broker.list_dags()
    if hasattr(broker, "get_all_dags"):
        return broker.get_all_dags()
    raise AttributeError("RedisBroker needs list_dags() or get_all_dags()")


def _save_dag_run(broker: RedisBroker, dag_run):
    if hasattr(broker, "save_dag_run"):
        broker.save_dag_run(dag_run)
    elif hasattr(broker, "create_dag_run"):
        broker.create_dag_run(dag_run)
    else:
        broker.client.set(
            broker._dag_run_key(dag_run.dag_run_id),
            dag_run.model_dump_json(),
        )


def _already_triggered(broker: RedisBroker, dag_id: str, slot_key: str) -> bool:
    redis_key = f"sched:fired:{dag_id}:{slot_key}"
    # NX sets the key only if it does not already exist; returns True if newly claimed
    claimed = broker.client.set(redis_key, "1", ex=120, nx=True)
    return not bool(claimed)


class CronScheduler:
    def __init__(self, poll_interval_sec: float | None = None):
        self.broker = RedisBroker()
        self.host_policy = detect_host_policy()
        self.poll_interval_sec = (
            poll_interval_sec
            if poll_interval_sec is not None
            else self.host_policy.poll_interval_sec
        )
        self.running = False

    def tick(self, now: datetime | None = None) -> list[str]:
        current = now or datetime.now(timezone.utc)
        triggered_run_ids: list[str] = []

        for dag in _iter_dags(self.broker):
            if not getattr(dag, "enabled", True):
                continue
            cron_expr = getattr(dag, "cron", None)
            if not cron_expr:
                continue
            if not croniter.is_valid(cron_expr):
                print(f"[scheduler] Invalid cron '{cron_expr}' on DAG '{dag.dag_id}'")
                continue

            itr = croniter(cron_expr, current)
            prev_dt = itr.get_prev(datetime)
            if prev_dt.tzinfo is None:
                prev_dt = prev_dt.replace(tzinfo=timezone.utc)

            # Trigger when the most recent scheduled slot falls within the current minute window
            elapsed_sec = (current - prev_dt).total_seconds()
            if 0 <= elapsed_sec < max(60.0, self.poll_interval_sec * 2):
                slot_key = prev_dt.strftime("%Y%m%d%H%M")
                if _already_triggered(self.broker, dag.dag_id, slot_key):
                    continue

                dag_run = build_dag_run(dag, triggered_by="cron")
                _save_dag_run(self.broker, dag_run)

                ready_tasks = get_ready_tasks(dag, dag_run)
                for task_run in ready_tasks:
                    self.broker.update_task_run(task_run) if hasattr(self.broker, "update_task_run") else None
                    self.broker.enqueue_task(task_run)

                triggered_run_ids.append(dag_run.dag_run_id)
                print(
                    f"[scheduler] Triggered '{dag.dag_id}' -> run {dag_run.dag_run_id} "
                    f"(slot {slot_key}, {len(ready_tasks)} ready tasks)"
                )

        return triggered_run_ids

    def start(self):
        self.running = True
        print(
            f"[scheduler] Started | tier={self.host_policy.tier} "
            f"poll={self.poll_interval_sec}s"
        )
        while self.running:
            try:
                self.tick()
                time.sleep(self.poll_interval_sec)
            except KeyboardInterrupt:
                self.stop()
            except Exception as exc:
                print(f"[scheduler] Loop error: {exc}")
                time.sleep(1)

    def stop(self):
        self.running = False
        print("[scheduler] Stopped")


if __name__ == "__main__":
    CronScheduler().start()