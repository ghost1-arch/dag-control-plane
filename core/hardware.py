from dataclasses import asdict, dataclass
import os

try:
    import psutil
except ImportError:
    psutil = None


@dataclass
class HostSchedulePolicy:
    tier: str
    cpu_count: int
    ram_gb: float
    available_ram_gb: float
    cpu_load_pct: float
    max_concurrency: int
    poll_interval_sec: float
    retry_base_delay_sec: float

    def to_dict(self) -> dict:
        return asdict(self)


def detect_host_policy() -> HostSchedulePolicy:
    cpu_count = os.cpu_count() or 2

    if psutil is not None:
        vm = psutil.virtual_memory()
        ram_gb = round(vm.total / (1024**3), 2)
        available_ram_gb = round(vm.available / (1024**3), 2)
        cpu_load_pct = round(psutil.cpu_percent(interval=0.1), 1)
    else:
        ram_gb = 8.0
        available_ram_gb = 4.0
        cpu_load_pct = 0.0

    # 1. Select build tier from CPU count and total RAM
    if cpu_count <= 4 or ram_gb < 8:
        tier = "low"
        max_concurrency = 1
        poll_interval_sec = 1.0
        retry_base_delay_sec = 2.0
    elif cpu_count <= 8 or ram_gb < 16:
        tier = "balanced"
        max_concurrency = 2
        poll_interval_sec = 0.5
        retry_base_delay_sec = 1.0
    else:
        tier = "high"
        max_concurrency = max(2, min(6, cpu_count // 2))
        poll_interval_sec = 0.25
        retry_base_delay_sec = 0.5

    # 2. Scale down concurrency when available RAM is tight or CPU is already busy
    if available_ram_gb < 1.5 or cpu_load_pct > 85.0:
        max_concurrency = 1

    return HostSchedulePolicy(
        tier=tier,
        cpu_count=cpu_count,
        ram_gb=ram_gb,
        available_ram_gb=available_ram_gb,
        cpu_load_pct=cpu_load_pct,
        max_concurrency=max_concurrency,
        poll_interval_sec=poll_interval_sec,
        retry_base_delay_sec=retry_base_delay_sec,
    )


if __name__ == "__main__":
    policy = detect_host_policy()
    print("Detected Host Policy:", policy.to_dict())