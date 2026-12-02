"""Persistencia transaccional de export-svc y coordinación de workers en PostgreSQL."""
import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

import asyncpg

from .logic import DURATION_BUCKETS

SCHEMA = """
CREATE TABLE IF NOT EXISTS export_jobs (
    id               uuid PRIMARY KEY,
    status           text NOT NULL,
    resource         text NOT NULL,
    format           text NOT NULL,
    params           jsonb NOT NULL DEFAULT '{}'::jsonb,
    worker_id        text,
    attempt_count    integer NOT NULL DEFAULT 0,
    lease_expires_at timestamptz,
    cancel_requested boolean NOT NULL DEFAULT FALSE,
    file_path        text,
    row_count        integer,
    duration_seconds double precision,
    error            text,
    created_at       timestamptz NOT NULL DEFAULT NOW(),
    started_at       timestamptz,
    finished_at      timestamptz,
    updated_at       timestamptz NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_export_jobs_claim
    ON export_jobs (status, lease_expires_at, created_at);
CREATE INDEX IF NOT EXISTS idx_export_jobs_created
    ON export_jobs (created_at DESC);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key  text PRIMARY KEY,
    request_hash     text NOT NULL,
    job_id           uuid NOT NULL REFERENCES export_jobs(id) ON DELETE CASCADE,
    created_at       timestamptz NOT NULL DEFAULT NOW(),
    expires_at       timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_idempotency_expires
    ON idempotency_keys (expires_at);

CREATE TABLE IF NOT EXISTS export_job_executions (
    id               bigserial PRIMARY KEY,
    job_id           uuid NOT NULL REFERENCES export_jobs(id) ON DELETE CASCADE,
    attempt          integer NOT NULL,
    worker_id        text NOT NULL,
    outcome          text NOT NULL,
    started_at       timestamptz NOT NULL DEFAULT NOW(),
    finished_at      timestamptz,
    UNIQUE (job_id, attempt)
);
CREATE INDEX IF NOT EXISTS idx_export_executions_job
    ON export_job_executions (job_id, attempt);
"""


class IdempotencyConflictError(Exception):
    """Misma Idempotency-Key dentro de 24 h con un cuerpo distinto (HTTP 422)."""


class JobNotFoundError(Exception):
    """Trabajo de exportación inexistente (HTTP 404)."""


class JobConflictError(Exception):
    """El estado actual del trabajo impide la operación (HTTP 409)."""

    def __init__(self, status: str, detail: str = ""):
        self.status = status
        self.detail = detail or f"no se puede cancelar un trabajo en estado {status}"
        super().__init__(self.detail)


def _safe_unlink(path: Path | str | None) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        pass


def _decode_row(record: asyncpg.Record) -> dict[str, Any]:
    data = dict(record)
    if isinstance(data.get("params"), str):
        data["params"] = json.loads(data["params"])
    return data


class ExportRepository:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    @classmethod
    async def connect(
        cls,
        database_url: str,
        min_size: int = 1,
        max_size: int = 10,
        retries: int = 20,
        retry_delay: float = 1.0,
    ) -> "ExportRepository":
        last_exc: Exception | None = None
        for attempt in range(1, retries + 1):
            try:
                pool = await asyncpg.create_pool(database_url, min_size=min_size, max_size=max_size)
                async with pool.acquire() as conn:
                    await conn.execute(SCHEMA)
                return cls(pool)
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt == retries:
                    raise
                await asyncio.sleep(retry_delay)
        raise RuntimeError(f"no se pudo conectar a export-db: {last_exc}")

    async def close(self) -> None:
        await self.pool.close()

    async def ping(self) -> bool:
        try:
            await self.pool.fetchval("SELECT 1")
            return True
        except Exception:  # noqa: BLE001
            return False

    async def create_job(
        self,
        *,
        params: dict[str, Any],
        request_hash: str,
        idempotency_key: str | None,
        ttl_hours: int = 24,
    ) -> tuple[dict[str, Any], bool]:
        """Crea un trabajo o retorna el existente si Idempotency-Key coincide dentro de la ventana."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                if idempotency_key:
                    await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", idempotency_key)
                    existing = await conn.fetchrow(
                        """
                        SELECT request_hash, job_id, (expires_at > NOW()) AS active
                        FROM idempotency_keys
                        WHERE idempotency_key = $1
                        """,
                        idempotency_key,
                    )
                    if existing is not None:
                        if existing["active"]:
                            if existing["request_hash"] != request_hash:
                                raise IdempotencyConflictError(
                                    "Idempotency-Key ya registrada con un cuerpo distinto dentro de las últimas 24 horas"
                                )
                            job_row = await conn.fetchrow(
                                "SELECT * FROM export_jobs WHERE id = $1",
                                existing["job_id"],
                            )
                            if job_row is not None:
                                return _decode_row(job_row), True
                        await conn.execute(
                            "DELETE FROM idempotency_keys WHERE idempotency_key = $1",
                            idempotency_key,
                        )

                job_id = uuid.uuid4()
                job_row = await conn.fetchrow(
                    """
                    INSERT INTO export_jobs (id, status, resource, format, params)
                    VALUES ($1, 'queued', $2, $3, $4::jsonb)
                    RETURNING *
                    """,
                    job_id,
                    params["resource"],
                    params["format"],
                    json.dumps(params, ensure_ascii=False),
                )
                if idempotency_key:
                    await conn.execute(
                        """
                        INSERT INTO idempotency_keys (idempotency_key, request_hash, job_id, expires_at)
                        VALUES ($1, $2, $3, NOW() + make_interval(hours => $4))
                        """,
                        idempotency_key,
                        request_hash,
                        job_id,
                        int(ttl_hours),
                    )
                return _decode_row(job_row), False

    async def get_job(self, job_id: uuid.UUID) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM export_jobs WHERE id = $1", job_id)
            if row is None:
                raise JobNotFoundError("trabajo de exportación no encontrado")
            exec_rows = await conn.fetch(
                """
                SELECT attempt, worker_id, outcome, started_at, finished_at
                FROM export_job_executions
                WHERE job_id = $1
                ORDER BY attempt ASC
                """,
                job_id,
            )
            return _decode_row(row), [dict(r) for r in exec_rows]

    async def list_jobs(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        async with self.pool.acquire() as conn:
            if status:
                rows = await conn.fetch(
                    """
                    SELECT * FROM export_jobs
                    WHERE status = $1
                    ORDER BY created_at DESC
                    LIMIT $2
                    """,
                    status,
                    limit,
                )
            else:
                rows = await conn.fetch(
                    """
                    SELECT * FROM export_jobs
                    ORDER BY created_at DESC
                    LIMIT $1
                    """,
                    limit,
                )
            return [_decode_row(r) for r in rows]

    async def request_cancel(self, job_id: uuid.UUID) -> tuple[dict[str, Any], str]:
        """Cancela un trabajo queued inmediatamente o solicita cancelación cooperativa en running."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT * FROM export_jobs WHERE id = $1 FOR UPDATE",
                    job_id,
                )
                if row is None:
                    raise JobNotFoundError("trabajo de exportación no encontrado")

                status = row["status"]
                if status == "queued":
                    updated = await conn.fetchrow(
                        """
                        UPDATE export_jobs
                        SET status = 'cancelled',
                            cancel_requested = TRUE,
                            finished_at = NOW(),
                            updated_at = NOW()
                        WHERE id = $1
                        RETURNING *
                        """,
                        job_id,
                    )
                    return _decode_row(updated), "cancelled_immediately"

                if status == "cancelled":
                    return _decode_row(row), "already_cancelled"

                if status == "running":
                    updated = await conn.fetchrow(
                        """
                        UPDATE export_jobs
                        SET cancel_requested = TRUE,
                            updated_at = NOW()
                        WHERE id = $1
                        RETURNING *
                        """,
                        job_id,
                    )
                    return _decode_row(updated), "cancel_requested"

                raise JobConflictError(status)

    async def reap_expired_cancelled(self) -> list[dict[str, Any]]:
        """Finaliza trabajos running con cancel_requested=true cuyo worker murió (lease expirado)."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    WITH expired AS (
                        SELECT id, worker_id, attempt_count
                        FROM export_jobs
                        WHERE status = 'running'
                          AND cancel_requested = TRUE
                          AND lease_expires_at < NOW()
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE export_jobs j
                    SET status = 'cancelled',
                        finished_at = NOW(),
                        lease_expires_at = NULL,
                        file_path = NULL,
                        updated_at = NOW()
                    FROM expired e
                    WHERE j.id = e.id
                    RETURNING j.id, e.worker_id AS prev_worker_id, e.attempt_count
                    """
                )
                for r in rows:
                    await conn.execute(
                        """
                        UPDATE export_job_executions
                        SET outcome = 'cancelled', finished_at = NOW()
                        WHERE job_id = $1 AND attempt = $2 AND outcome = 'running'
                        """,
                        r["id"],
                        r["attempt_count"],
                    )
                return [dict(r) for r in rows]

    async def claim_next_job(self, worker_id: str, lease_seconds: float) -> tuple[dict[str, Any], bool] | None:
        """Toma atómica (FOR UPDATE SKIP LOCKED) de un trabajo queued o con lease expirado."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    WITH candidate AS (
                        SELECT id, status AS prev_status, worker_id AS prev_worker_id, attempt_count AS prev_attempt
                        FROM export_jobs
                        WHERE status = 'queued'
                           OR (status = 'running' AND lease_expires_at < NOW() AND cancel_requested = FALSE)
                        ORDER BY created_at ASC, id ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT 1
                    )
                    UPDATE export_jobs j
                    SET status = 'running',
                        worker_id = $1,
                        attempt_count = j.attempt_count + 1,
                        started_at = COALESCE(j.started_at, NOW()),
                        lease_expires_at = NOW() + make_interval(secs => $2),
                        updated_at = NOW()
                    FROM candidate c
                    WHERE j.id = c.id
                    RETURNING j.*, c.prev_status, c.prev_worker_id, c.prev_attempt
                    """,
                    worker_id,
                    float(lease_seconds),
                )
                if row is None:
                    return None

                reclaimed = row["prev_status"] == "running"
                if reclaimed and row["prev_attempt"] > 0:
                    await conn.execute(
                        """
                        UPDATE export_job_executions
                        SET outcome = 'expired', finished_at = NOW()
                        WHERE job_id = $1 AND attempt = $2 AND outcome = 'running'
                        """,
                        row["id"],
                        row["prev_attempt"],
                    )

                await conn.execute(
                    """
                    INSERT INTO export_job_executions (job_id, attempt, worker_id, outcome)
                    VALUES ($1, $2, $3, 'running')
                    """,
                    row["id"],
                    row["attempt_count"],
                    worker_id,
                )
                return _decode_row(row), reclaimed

    async def check_and_heartbeat(
        self,
        *,
        job_id: uuid.UUID,
        worker_id: str,
        attempt: int,
        lease_seconds: float,
        renew_lease: bool,
    ) -> str:
        """Verifica fencing/cancelación y opcionalmente renueva el lease. Retorna ok | cancel | lost_lease."""
        async with self.pool.acquire() as conn:
            if renew_lease:
                row = await conn.fetchrow(
                    """
                    UPDATE export_jobs
                    SET lease_expires_at = NOW() + make_interval(secs => $1),
                        updated_at = NOW()
                    WHERE id = $2
                      AND status = 'running'
                      AND worker_id = $3
                      AND attempt_count = $4
                    RETURNING cancel_requested
                    """,
                    float(lease_seconds),
                    job_id,
                    worker_id,
                    attempt,
                )
                if row is None:
                    return "lost_lease"
                return "cancel" if row["cancel_requested"] else "ok"

            row = await conn.fetchrow(
                """
                SELECT status, worker_id, attempt_count, cancel_requested
                FROM export_jobs
                WHERE id = $1
                """,
                job_id,
            )
            if (
                row is None
                or row["status"] != "running"
                or row["worker_id"] != worker_id
                or row["attempt_count"] != attempt
            ):
                return "lost_lease"
            return "cancel" if row["cancel_requested"] else "ok"

    async def complete_job_atomically(
        self,
        *,
        job_id: uuid.UUID,
        worker_id: str,
        attempt: int,
        tmp_path: Path,
        final_path: Path,
        row_count: int,
        duration_seconds: float,
    ) -> str:
        """Confirma el trabajo bajo FOR UPDATE: evita carreras entre finalización y DELETE."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT status, worker_id, attempt_count, cancel_requested
                    FROM export_jobs
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    job_id,
                )
                if (
                    row is None
                    or row["status"] != "running"
                    or row["worker_id"] != worker_id
                    or row["attempt_count"] != attempt
                ):
                    _safe_unlink(tmp_path)
                    return "lost_lease"

                if row["cancel_requested"]:
                    _safe_unlink(tmp_path)
                    _safe_unlink(final_path)
                    await conn.execute(
                        """
                        UPDATE export_jobs
                        SET status = 'cancelled',
                            finished_at = NOW(),
                            lease_expires_at = NULL,
                            file_path = NULL,
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        job_id,
                    )
                    await conn.execute(
                        """
                        UPDATE export_job_executions
                        SET outcome = 'cancelled', finished_at = NOW()
                        WHERE job_id = $1 AND attempt = $2
                        """,
                        job_id,
                        attempt,
                    )
                    return "cancelled"

                os.replace(tmp_path, final_path)
                await conn.execute(
                    """
                    UPDATE export_jobs
                    SET status = 'done',
                        file_path = $2,
                        row_count = $3,
                        duration_seconds = $4,
                        finished_at = NOW(),
                        lease_expires_at = NULL,
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    job_id,
                    str(final_path),
                    int(row_count),
                    float(duration_seconds),
                )
                await conn.execute(
                    """
                    UPDATE export_job_executions
                    SET outcome = 'done', finished_at = NOW()
                    WHERE job_id = $1 AND attempt = $2
                    """,
                    job_id,
                    attempt,
                )
                return "done"

    async def mark_cancelled(
        self,
        *,
        job_id: uuid.UUID,
        worker_id: str,
        attempt: int,
        tmp_path: Path,
        final_path: Path,
    ) -> bool:
        _safe_unlink(tmp_path)
        _safe_unlink(final_path)
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                updated = await conn.fetchval(
                    """
                    UPDATE export_jobs
                    SET status = 'cancelled',
                        finished_at = NOW(),
                        lease_expires_at = NULL,
                        file_path = NULL,
                        updated_at = NOW()
                    WHERE id = $1
                      AND status = 'running'
                      AND worker_id = $2
                      AND attempt_count = $3
                    RETURNING id
                    """,
                    job_id,
                    worker_id,
                    attempt,
                )
                if updated is None:
                    return False
                await conn.execute(
                    """
                    UPDATE export_job_executions
                    SET outcome = 'cancelled', finished_at = NOW()
                    WHERE job_id = $1 AND attempt = $2
                    """,
                    job_id,
                    attempt,
                )
                return True

    async def mark_failed(
        self,
        *,
        job_id: uuid.UUID,
        worker_id: str,
        attempt: int,
        error_message: str,
        duration_seconds: float,
        tmp_path: Path,
    ) -> bool:
        _safe_unlink(tmp_path)
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                updated = await conn.fetchval(
                    """
                    UPDATE export_jobs
                    SET status = 'failed',
                        error = $4,
                        duration_seconds = $5,
                        finished_at = NOW(),
                        lease_expires_at = NULL,
                        file_path = NULL,
                        updated_at = NOW()
                    WHERE id = $1
                      AND status = 'running'
                      AND worker_id = $2
                      AND attempt_count = $3
                    RETURNING id
                    """,
                    job_id,
                    worker_id,
                    attempt,
                    error_message[:500],
                    float(duration_seconds),
                )
                if updated is None:
                    return False
                await conn.execute(
                    """
                    UPDATE export_job_executions
                    SET outcome = 'failed', finished_at = NOW()
                    WHERE job_id = $1 AND attempt = $2
                    """,
                    job_id,
                    attempt,
                )
                return True

    async def get_queue_depth(self) -> int:
        async with self.pool.acquire() as conn:
            val = await conn.fetchval("SELECT COUNT(*) FROM export_jobs WHERE status = 'queued'")
            return int(val or 0)

    async def get_metrics_snapshot(self) -> dict[str, Any]:
        """Consulta depth actual de la cola y histograma acumulado de duración de trabajos."""
        bucket_exprs = ", ".join(
            f"COUNT(*) FILTER (WHERE duration_seconds IS NOT NULL AND duration_seconds <= {b}) AS b_{idx}"
            for idx, b in enumerate(DURATION_BUCKETS)
        )
        query = f"""
        SELECT
            COUNT(*) FILTER (WHERE status = 'queued') AS queue_depth,
            COUNT(*) FILTER (WHERE duration_seconds IS NOT NULL) AS total_count,
            COALESCE(SUM(duration_seconds) FILTER (WHERE duration_seconds IS NOT NULL), 0.0) AS total_sum,
            {bucket_exprs}
        FROM export_jobs
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(query)
        buckets = [(b, int(row[f"b_{idx}"] or 0)) for idx, b in enumerate(DURATION_BUCKETS)]
        return {
            "queue_depth": int(row["queue_depth"] or 0),
            "buckets": buckets,
            "count": int(row["total_count"] or 0),
            "sum": float(row["total_sum"] or 0.0),
        }
