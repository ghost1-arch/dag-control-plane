import random


def get_retry_delay(attempt: int, base_delay: float = 1.0, max_delay: float = 60.0) -> float:
    delay = base_delay * (2 ** max(0, attempt))
    jitter = random.uniform(0, 0.25 * delay)
    return min(max_delay, delay + jitter)