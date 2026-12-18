from fastapi import APIRouter, HTTPException
from core.broker import RedisBroker

router = APIRouter(prefix="/runs", tags=["runs"])
broker = RedisBroker()


@router.get("/{dag_run_id}")
def get_run(dag_run_id: str):
    # Adjust the method name if your RedisBroker uses a different getter
    # (for example: broker.get_run(dag_run_id) or reading the Redis key directly).
    if hasattr(broker, "get_dag_run"):
        dag_run = broker.get_dag_run(dag_run_id)
    elif hasattr(broker, "get_run"):
        dag_run = broker.get_run(dag_run_id)
    else:
        raise HTTPException(
            status_code=500,
            detail="RedisBroker is missing get_dag_run / get_run lookup method",
        )

    if not dag_run:
        raise HTTPException(status_code=404, detail=f"Run not found: {dag_run_id}")

    return dag_run.model_dump() if hasattr(dag_run, "model_dump") else dag_run