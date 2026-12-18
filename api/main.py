from contextlib import asynccontextmanager
import os
from pathlib import Path
from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.responses import Response
from api.routes import auth, dags, runs, tasks, workers
from api.routes.auth import require_auth
from core.hardware import detect_host_policy

BASE_DIR = Path(__file__).resolve().parent.parent
UI_DIR = BASE_DIR / "ui"
AUTH_REQUIRED = os.getenv("AUTH_REQUIRED", "false").lower() in {"1", "true", "yes"}


class NoCacheStaticFiles(StaticFiles):
    async def get_response(self, path: str, scope):
        response: Response = await super().get_response(path, scope)
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
        return response


@asynccontextmanager
async def lifespan(app: FastAPI):
    policy = detect_host_policy()
    app.state.host_policy = policy
    print(
        f"Host scheduling policy detected: tier={policy.tier} "
        f"cpu={policy.cpu_count} ram={policy.ram_gb}GB "
        f"concurrency={policy.max_concurrency} poll={policy.poll_interval_sec}s"
    )
    yield


app = FastAPI(title="DAG Control Plane API", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

protected_deps = [Depends(require_auth)] if AUTH_REQUIRED else []

app.include_router(auth.router)
app.include_router(dags.router, dependencies=protected_deps)
app.include_router(tasks.router, dependencies=protected_deps)
app.include_router(workers.router, dependencies=protected_deps)
app.include_router(runs.router, dependencies=protected_deps)


@app.get("/health")
def health(request: Request):
    policy = getattr(request.app.state, "host_policy", None)
    return {
        "status": "ok",
        "auth_required": AUTH_REQUIRED,
        "ui_dir": str(UI_DIR),
        "ui_exists": UI_DIR.exists(),
        "styles_exists": (UI_DIR / "styles.css").exists(),
        "login_exists": (UI_DIR / "login.html").exists(),
        "host_policy": policy.to_dict() if policy else None,
    }


@app.get("/system/host-policy", tags=["system"])
def get_host_policy(request: Request):
    policy = getattr(request.app.state, "host_policy", None)
    if policy is None:
        policy = detect_host_policy()
        request.app.state.host_policy = policy
    return policy.to_dict()


@app.get("/styles.css")
def serve_styles():
    css_path = UI_DIR / "styles.css"
    if not css_path.exists():
        return JSONResponse(status_code=404, content={"detail": f"Missing {css_path}"})
    return FileResponse(
        css_path,
        media_type="text/css",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.get("/login.html", include_in_schema=False)
def serve_login():
    login_path = UI_DIR / "login.html"
    if not login_path.exists():
        return JSONResponse(status_code=404, content={"detail": f"Missing {login_path}"})
    return FileResponse(
        login_path,
        media_type="text/html",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


if UI_DIR.exists():
    app.mount("/", NoCacheStaticFiles(directory=str(UI_DIR), html=True), name="ui")