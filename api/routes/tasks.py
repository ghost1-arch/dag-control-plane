from fastapi import APIRouter, HTTPException
from core.broker import RedisBroker
from core.models import DAGRunStatus, TaskStatus

router = APIRouter(prefix="/tasks", tags=["tasks"])
broker = RedisBroker()


@router.get("/dlq")
def list_dlq():
    raw_items = broker.client.lrange(broker.dlq_key, 0, 99)
    items = []
    for run_id in raw_items:
        tr = broker.get_task_run(run_id)
        if tr:
            items.append(tr.model_dump())
    return items


@router.post("/{run_id}/retry")
def retry_task_run(run_id: str):
    task_run = broker.get_task_run(run_id)
    if not task_run:
        raise HTTPException(status_code=404, detail="TaskRun not found")

    task_run.status = TaskStatus.QUEUED
    task_run.attempt = 0
    task_run.error = None
    task_run.started_at = None
    task_run.finished_at = None
    broker.update_task_run(task_run)
    broker.client.lrem(broker.dlq_key, 0, run_id)

    dag_run = broker.get_dag_run(task_run.dag_run_id)
    if dag_run:
        dag_run.status = DAGRunStatus.RUNNING
        dag_run.finished_at = None
        dag_run.task_runs[task_run.task_id] = task_run
        broker.client.set(
            broker._dag_run_key(dag_run.dag_run_id),
            dag_run.model_dump_json(),
        )

    broker.enqueue_task(task_run)
    return {"status": "requeued", "run_id": run_id, "task_id": task_run.task_id}