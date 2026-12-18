
# DAG Control Plane

Distributed task scheduler and DAG orchestrator built with FastAPI, Redis, background workers, and a cron daemon.

## Local Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
uvicorn api.main:app --reload --host 127.0.0.1 --port 8000