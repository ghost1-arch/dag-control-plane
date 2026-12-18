from collections import defaultdict, deque
import uuid
from core.models import DAGDefinition, DAGRun, DAGRunStatus, TaskRun, TaskStatus, utc_now


class CycleDetectedError(ValueError):
    """Raised when a DAG definition contains a dependency cycle."""


def validate_and_sort_dag(dag: DAGDefinition) -> list[str]:
    task_map = {t.task_id: t for t in dag.tasks}
    if len(task_map) != len(dag.tasks):
        raise ValueError("Duplicate task_id found in DAG definition")

    in_degree: dict[str, int] = {t.task_id: 0 for t in dag.tasks}
    dependents: dict[str, list[str]] = defaultdict(list)

    for task in dag.tasks:
        for dep in task.depends_on:
            if dep not in task_map:
                raise ValueError(f"Task '{task.task_id}' depends on unknown task '{dep}'")
            in_degree[task.task_id] += 1
            dependents[dep].append(task.task_id)

    queue = deque([tid for tid, deg in in_degree.items() if deg == 0])
    order: list[str] = []

    while queue:
        current = queue.popleft()
        order.append(current)
        for nxt in dependents[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(order) != len(dag.tasks):
        raise CycleDetectedError("Cycle detected in DAG task dependencies")

    return order


def build_dag_run(dag: DAGDefinition, triggered_by: str = "manual") -> DAGRun:
    validate_and_sort_dag(dag)
    dag_run_id = str(uuid.uuid4())
    task_runs: dict[str, TaskRun] = {}

    for task in dag.tasks:
        task_run = TaskRun(
            run_id=str(uuid.uuid4()),
            dag_id=dag.dag_id,
            dag_run_id=dag_run_id,
            task_id=task.task_id,
            handler=task.handler,
            payload=dict(task.payload),
            max_retries=task.max_retries,
            status=TaskStatus.PENDING,
        )
        task_runs[task.task_id] = task_run

    return DAGRun(
        dag_run_id=dag_run_id,
        dag_id=dag.dag_id,
        status=DAGRunStatus.RUNNING,
        triggered_by=triggered_by,
        created_at=utc_now(),
        task_runs=task_runs,
    )


def create_dag_run(dag: DAGDefinition, triggered_by: str = "manual") -> DAGRun:
    return build_dag_run(dag, triggered_by=triggered_by)


def get_ready_tasks(dag: DAGDefinition, dag_run: DAGRun) -> list[TaskRun]:
    ready: list[TaskRun] = []

    for task in dag.tasks:
        tr = dag_run.task_runs.get(task.task_id)
        if not tr or tr.status != TaskStatus.PENDING:
            continue

        deps_met = all(
            dag_run.task_runs.get(dep_id) is not None
            and dag_run.task_runs[dep_id].status == TaskStatus.SUCCESS
            for dep_id in task.depends_on
        )
        if deps_met:
            tr.status = TaskStatus.QUEUED
            ready.append(tr)

    return ready