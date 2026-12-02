"""API HTTP de export-svc (Variante D): creación idempotente, consulta, descarga y cancelación."""
import json
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, REGISTRY, generate_latest

from .config import settings
from .db import (
    ExportRepository,
    IdempotencyConflictError,
    JobConflictError,
    JobNotFoundError,
)
from .logic import (
    VALID_STATUSES,
    ValidationError,
    canonical_body_hash,
    serialize_job,
    validate_export_request,
)
from .observability import (
    ExportMetricsCollector,
    RequestContextMiddleware,
    log_state_change,
    setup_logging,
)
from .tracing import setup_tracing

log = setup_logging(settings.service_name)
setup_tracing(settings.service_name)


def _error(code: int, error: str, detail: str) -> JSONResponse:
    return JSONResponse(status_code=code, content={"error": error, "detail": detail})


def _parse_uuid(raw_id: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw_id)
    except ValueError:
        return None


def create_app(
    repo: Any | None = None,
    *,
    export_dir: str | None = None,
    use_default_registry: bool = False,
) -> FastAPI:
    state: dict[str, Any] = {}
    resolved_export_dir = Path(export_dir or settings.export_dir)
    registry = REGISTRY if use_default_registry else CollectorRegistry()
    collector = ExportMetricsCollector()
    registry.register(collector)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if not resolved_export_dir.exists():
            try:
                os.makedirs(resolved_export_dir, exist_ok=True)
            except OSError:
                pass
        if repo is not None:
            state["repo"] = repo
            owns_repo = False
        else:
            state["repo"] = await ExportRepository.connect(settings.database_url)
            owns_repo = True
        log.info("export-svc iniciado")
        yield
        if owns_repo and "repo" in state:
            await state["repo"].close()

    app = FastAPI(title="export-svc", version="1.0.0", lifespan=lifespan)
    app.add_middleware(RequestContextMiddleware)

    def _repo():
        return state["repo"]

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz():
        db_ok = await _repo().ping() if "repo" in state else False
        return JSONResponse(
            status_code=200 if db_ok else 503,
            content={"status": "ready" if db_ok else "not_ready", "database": db_ok},
        )

    @app.get("/metrics")
    async def metrics():
        if "repo" in state:
            try:
                snapshot = await _repo().get_metrics_snapshot()
                collector.update(snapshot)
            except Exception as exc:  # noqa: BLE001
                log.warning("no se pudo actualizar snapshot de métricas: %s", exc)
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v2/exports")
    async def create_export(request: Request):
        raw_bytes = await request.body()
        if not raw_bytes or not raw_bytes.strip():
            raw_body: dict[str, Any] = {}
        else:
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return _error(400, "bad_request", "el cuerpo debe ser JSON válido")
            if not isinstance(parsed, dict):
                return _error(400, "bad_request", "el cuerpo debe ser un objeto JSON")
            raw_body = parsed

        try:
            params = validate_export_request(raw_body)
        except ValidationError as exc:
            return _error(400, "bad_request", str(exc))

        idem_key = request.headers.get("idempotency-key")
        if idem_key is not None:
            idem_key = idem_key.strip()
            if not idem_key or len(idem_key) > 255:
                return _error(400, "bad_request", "Idempotency-Key debe tener entre 1 y 255 caracteres")

        req_hash = canonical_body_hash(raw_body)
        try:
            job, replayed = await _repo().create_job(
                params=params,
                request_hash=req_hash,
                idempotency_key=idem_key,
                ttl_hours=settings.idempotency_ttl_hours,
            )
        except IdempotencyConflictError as exc:
            return _error(422, "idempotency_conflict", str(exc))

        if not replayed:
            log_state_change(
                log,
                job_id=str(job["id"]),
                worker_id="api",
                from_status="none",
                to_status="queued",
                detail=f"resource={params['resource']} format={params['format']}",
            )

        headers: dict[str, str] = {}
        if idem_key is not None:
            headers["Idempotency-Replayed"] = "true" if replayed else "false"

        return JSONResponse(status_code=202, content=serialize_job(job), headers=headers)

    @app.get("/v2/exports")
    async def list_exports(
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ):
        if status is not None and status not in VALID_STATUSES:
            return _error(400, "bad_request", f"status inválido: debe ser uno de {', '.join(VALID_STATUSES)}")
        jobs = await _repo().list_jobs(status=status, limit=limit)
        return {"count": len(jobs), "jobs": [serialize_job(j) for j in jobs]}

    @app.get("/v2/exports/{job_id}")
    async def get_export(job_id: str):
        parsed = _parse_uuid(job_id)
        if parsed is None:
            return _error(404, "not_found", "trabajo de exportación no encontrado")
        try:
            job, executions = await _repo().get_job(parsed)
        except JobNotFoundError as exc:
            return _error(404, "not_found", str(exc))
        return serialize_job(job, executions=executions)

    @app.delete("/v2/exports/{job_id}")
    async def cancel_export(job_id: str):
        parsed = _parse_uuid(job_id)
        if parsed is None:
            return _error(404, "not_found", "trabajo de exportación no encontrado")
        try:
            job, action = await _repo().request_cancel(parsed)
        except JobNotFoundError as exc:
            return _error(404, "not_found", str(exc))
        except JobConflictError as exc:
            return _error(409, "conflict", exc.detail)

        if action == "cancelled_immediately":
            log_state_change(
                log,
                job_id=str(job["id"]),
                worker_id="api",
                from_status="queued",
                to_status="cancelled",
            )
            return JSONResponse(status_code=200, content=serialize_job(job))

        if action == "already_cancelled":
            return JSONResponse(status_code=200, content=serialize_job(job))

        # action == "cancel_requested" (trabajo en estado running)
        log_state_change(
            log,
            job_id=str(job["id"]),
            worker_id=str(job.get("worker_id") or "api"),
            from_status="running",
            to_status="cancel_requested",
        )
        return JSONResponse(status_code=202, content=serialize_job(job))

    @app.get("/v2/exports/{job_id}/download")
    async def download_export(job_id: str):
        parsed = _parse_uuid(job_id)
        if parsed is None:
            return _error(404, "not_found", "trabajo de exportación no encontrado")
        try:
            job, _ = await _repo().get_job(parsed)
        except JobNotFoundError as exc:
            return _error(404, "not_found", str(exc))

        if job["status"] != "done" or not job.get("file_path"):
            return _error(
                409,
                "conflict",
                f"el trabajo está en estado {job['status']} y no tiene archivo descargable",
            )

        file_path = Path(job["file_path"]).resolve()
        try:
            file_path.relative_to(resolved_export_dir.resolve())
        except ValueError:
            return _error(404, "not_found", "archivo de exportación no disponible")

        if not file_path.is_file():
            return _error(404, "not_found", "archivo de exportación no encontrado en disco")

        media_type = "application/json" if job["format"] == "json" else "text/csv; charset=utf-8"
        return FileResponse(
            path=file_path,
            media_type=media_type,
            filename=f"export-{job['id']}.{job['format']}",
        )

    return app


app = create_app(use_default_registry=True)
