import random
import time
from typing import Any, Callable

TASK_REGISTRY: dict[str, Callable[[dict[str, Any], dict[str, Any]], Any]] = {}


def task(name: str):
    def decorator(fn: Callable[[dict[str, Any], dict[str, Any]], Any]):
        TASK_REGISTRY[name] = fn
        return fn
    return decorator


def get_task(name: str) -> Callable[[dict[str, Any], dict[str, Any]], Any]:
    if name not in TASK_REGISTRY:
        raise KeyError(f"Unknown task handler: {name}")
    return TASK_REGISTRY[name]


@task("echo")
def echo_task(payload: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
    return {
        "echo": payload,
        "upstream": context.get("upstream", {}),
    }


@task("sleep_job")
def sleep_job(payload: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
    seconds = float(payload.get("seconds", 1))
    time.sleep(seconds)
    return {
        "slept_seconds": seconds,
        "upstream": context.get("upstream", {}),
    }


@task("transform_data")
def transform_data(payload: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
    upstream = context.get("upstream", {})
    multiplier = payload.get("multiplier", 2)
    extracted = upstream.get("extract", {}).get("echo", {})
    base_val = extracted.get("value", 10)
    return {
        "input_value": base_val,
        "transformed_value": base_val * multiplier,
    }


@task("flaky_job")
def flaky_job(payload: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
    """Fails deterministically for the first `fail_times` attempts, or randomly by `fail_rate`."""
    attempt = context.get("attempt", 0)
    fail_times = int(payload.get("fail_times", 0))
    if attempt < fail_times:
        raise RuntimeError(f"Simulated failure on attempt {attempt + 1}/{fail_times}")

    fail_rate = float(payload.get("fail_rate", 0.0))
    if fail_rate > 0 and random.random() < fail_rate:
        raise RuntimeError("Simulated transient failure")

    return {"status": "recovered", "attempt": attempt + 1}