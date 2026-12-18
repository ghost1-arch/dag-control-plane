from fastapi import APIRouter, HTTPException
from core.broker import RedisBroker
from core.dag_engine import CycleDetectedError, create_dag_run, get_ready_tasks
from core.models import DAGDefinition


router = APIRouter(prefix="/dags", tags=["dags"])
broker = RedisBroker()


@router.post("")
def register_dag(dag: DAGDefinition):
    try:
        create_dag_run(dag)
        broker.save_dag_definition(dag)
    except (CycleDetectedError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}") from exc

    return {"dag_id": dag.dag_id, "saved": True}


@router.get("")
def list_dags():
    return broker.list_dag_definitions()


@router.get("/{dag_id}")
def get_dag(dag_id: str):
    dag = broker.get_dag_definition(dag_id)
    if not dag:
        raise HTTPException(status_code=404, detail=f"DAG not found: {dag_id}")
    return dag


@router.post("/{dag_id}/trigger")
def trigger_dag(dag_id: str):
    dag = broker.get_dag_definition(dag_id)
    if not dag:
        raise HTTPException(status_code=404, detail=f"DAG not found: {dag_id}")

    try:
        dag_run = create_dag_run(dag)
    except (CycleDetectedError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}") from exc

    broker.save_dag_run(dag_run)

    ready_tasks = get_ready_tasks(dag, dag_run)
    for task_run in ready_tasks:
        broker.enqueue_task(task_run)

    return {"dag_run_id": dag_run.dag_run_id, "status": dag_run.status}