"""Pruebas unitarias de la API FastAPI de export-svc (R1, R4, R5) con repositorio en memoria."""
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.db import IdempotencyConflictError, JobConflictError, JobNotFoundError
from app.logic import DURATION_BUCKETS
from app.main import create_app
from app.observability import JsonFormatter


class FakeExportRepository:
    def __init__(self) -> None:
        self.jobs: dict[uuid.UUID, dict[str, Any]] = {}
        self.executions: dict[uuid.UUID, list[dict[str, Any]]] = {}
        self.idem: dict[str, tuple[str, uuid.UUID, datetime]] = {}

    async def ping(self) -> bool:
        return True

    async def close(self) -> None:
        return None

    async def create_job(
        self,
        *,
        params: dict[str, Any],
        request_hash: str,
        idempotency_key: str | None,
        ttl_hours: int = 24,
    ) -> tuple[dict[str, Any], bool]:
        now = datetime.now(timezone.utc)
        if idempotency_key and idempotency_key in self.idem:
            saved_hash, saved_id, expires_at = self.idem[idempotency_key]
            if expires_at > now:
                if saved_hash != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key usada con cuerpo distinto")
                return dict(self.jobs[saved_id]), True
            del self.idem[idempotency_key]

        job_id = uuid.uuid4()
        row = {
            "id": job_id,
            "status": "queued",
            "resource": params["resource"],
            "format": params["format"],
            "params": params,
            "worker_id": None,
            "attempt_count": 0,
            "cancel_requested": False,
            "file_path": None,
            "row_count": None,
            "duration_seconds": None,
            "error": None,
            "created_at": now,
            "started_at": None,
            "finished_at": None,
        }
        self.jobs[job_id] = row
        self.executions[job_id] = []
        if idempotency_key:
            self.idem[idempotency_key] = (request_hash, job_id, now + timedelta(hours=ttl_hours))
        return dict(row), False

    async def get_job(self, job_id: uuid.UUID) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if job_id not in self.jobs:
            raise JobNotFoundError("no encontrado")
        return dict(self.jobs[job_id]), list(self.executions[job_id])

    async def list_jobs(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        rows = list(self.jobs.values())
        if status:
            rows = [r for r in rows if r["status"] == status]
        rows.sort(key=lambda r: r["created_at"], reverse=True)
        return [dict(r) for r in rows[:limit]]

    async def request_cancel(self, job_id: uuid.UUID) -> tuple[dict[str, Any], str]:
        if job_id not in self.jobs:
            raise JobNotFoundError("no encontrado")
        row = self.jobs[job_id]
        if row["status"] == "queued":
            row["status"] = "cancelled"
            row["cancel_requested"] = True
            row["finished_at"] = datetime.now(timezone.utc)
            return dict(row), "cancelled_immediately"
        if row["status"] == "cancelled":
            return dict(row), "already_cancelled"
        if row["status"] == "running":
            row["cancel_requested"] = True
            return dict(row), "cancel_requested"
        raise JobConflictError(row["status"])

    async def get_metrics_snapshot(self) -> dict[str, Any]:
        queued = sum(1 for j in self.jobs.values() if j["status"] == "queued")
        durations = [float(j["duration_seconds"]) for j in self.jobs.values() if j.get("duration_seconds") is not None]
        buckets = [(b, sum(1 for d in durations if d <= b)) for b in DURATION_BUCKETS]
        return {
            "queue_depth": queued,
            "buckets": buckets,
            "count": len(durations),
            "sum": sum(durations),
        }


def test_r1_idempotency_key_mismo_cuerpo_y_conflicto_422(tmp_path: Path):
    repo = FakeExportRepository()
    app = create_app(repo=repo, export_dir=str(tmp_path), use_default_registry=False)
    with TestClient(app) as client:
        r1 = client.post(
            "/v2/exports",
            headers={"Idempotency-Key": "clave-001"},
            json={"resource": "outfits", "format": "csv", "owner_id": 1},
        )
        assert r1.status_code == 202
        assert r1.headers.get("Idempotency-Replayed") == "false"
        job_id = r1.json()["job_id"]

        # Misma clave, mismo cuerpo (claves en otro orden) -> mismo job_id
        r2 = client.post(
            "/v2/exports",
            headers={"Idempotency-Key": "clave-001"},
            json={"owner_id": 1, "format": "csv", "resource": "outfits"},
        )
        assert r2.status_code == 202
        assert r2.headers.get("Idempotency-Replayed") == "true"
        assert r2.json()["job_id"] == job_id

        # Misma clave, cuerpo distinto -> 422
        r3 = client.post(
            "/v2/exports",
            headers={"Idempotency-Key": "clave-001"},
            json={"resource": "outfits", "format": "json", "owner_id": 1},
        )
        assert r3.status_code == 422
        assert r3.json()["error"] == "idempotency_conflict"

        # Si la clave venció (>24h), crea un job_id nuevo
        saved_hash, saved_id, _ = repo.idem["clave-001"]
        repo.idem["clave-001"] = (saved_hash, saved_id, datetime.now(timezone.utc) - timedelta(seconds=5))
        r4 = client.post(
            "/v2/exports",
            headers={"Idempotency-Key": "clave-001"},
            json={"resource": "outfits", "format": "json", "owner_id": 1},
        )
        assert r4.status_code == 202
        assert r4.json()["job_id"] != job_id


def test_r4_cancelacion_por_estado_queued_running_done_y_download(tmp_path: Path):
    repo = FakeExportRepository()
    app = create_app(repo=repo, export_dir=str(tmp_path), use_default_registry=False)
    with TestClient(app) as client:
        # 1) queued -> cancelled de inmediato (200)
        q_id = client.post("/v2/exports", json={"format": "csv"}).json()["job_id"]
        res_q = client.delete(f"/v2/exports/{q_id}")
        assert res_q.status_code == 200
        assert res_q.json()["status"] == "cancelled"
        assert client.get(f"/v2/exports/{q_id}/download").status_code == 409

        # 2) running -> 202 y cancel_requested=True
        r_id = client.post("/v2/exports", json={"format": "csv"}).json()["job_id"]
        repo.jobs[uuid.UUID(r_id)]["status"] = "running"
        repo.jobs[uuid.UUID(r_id)]["worker_id"] = "worker-test-1"
        res_r = client.delete(f"/v2/exports/{r_id}")
        assert res_r.status_code == 202
        assert res_r.json()["cancel_requested"] is True

        # 3) done -> 409 Conflict y archivo descargable
        d_id = client.post("/v2/exports", json={"format": "csv"}).json()["job_id"]
        out_file = tmp_path / f"{d_id}.csv"
        out_file.write_text("id,name\n1,Casual\n", encoding="utf-8")
        repo.jobs[uuid.UUID(d_id)]["status"] = "done"
        repo.jobs[uuid.UUID(d_id)]["file_path"] = str(out_file)
        repo.jobs[uuid.UUID(d_id)]["duration_seconds"] = 0.42

        res_d = client.delete(f"/v2/exports/{d_id}")
        assert res_d.status_code == 409
        dl = client.get(f"/v2/exports/{d_id}/download")
        assert dl.status_code == 200
        assert "Casual" in dl.text

        # 4) inexistente -> 404
        assert client.delete(f"/v2/exports/{uuid.uuid4()}").status_code == 404


def test_r5_metricas_prometheus_y_logs_json_con_job_id_y_worker_id(tmp_path: Path):
    repo = FakeExportRepository()
    app = create_app(repo=repo, export_dir=str(tmp_path), use_default_registry=False)

    captured_json: list[dict[str, Any]] = []

    class CaptureHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            line = JsonFormatter("export-svc").format(record)
            captured_json.append(json.loads(line))

    handler = CaptureHandler()
    svc_logger = logging.getLogger("export-svc")
    svc_logger.addHandler(handler)
    try:
        with TestClient(app) as client:
            r1 = client.post("/v2/exports", json={"format": "csv"})
            jid = r1.json()["job_id"]
            repo.jobs[uuid.UUID(jid)]["duration_seconds"] = 0.75

            metrics_res = client.get("/metrics")
            assert metrics_res.status_code == 200
            body = metrics_res.text
            assert "export_queue_depth 1.0" in body
            assert "export_job_duration_seconds_bucket" in body
            assert "export_job_duration_seconds_count 1.0" in body
            assert "export_job_duration_seconds_sum 0.75" in body
    finally:
        svc_logger.removeHandler(handler)

    state_logs = [entry for entry in captured_json if entry.get("event") == "job_state_change"]
    assert len(state_logs) >= 1
    assert state_logs[0]["job_id"] == jid
    assert state_logs[0]["worker_id"] == "api"
    assert state_logs[0]["to_status"] == "queued"

