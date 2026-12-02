"""export-worker: consumidor competitivo escalable con toma atómica, lease/heartbeat y cancelación <= 2 s."""
import asyncio
import glob
import json
import os
import signal
import time
import uuid
from pathlib import Path
from typing import Any

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest

from .config import settings
from .db import ExportRepository, _safe_unlink
from .logic import DURATION_BUCKETS, export_paths, format_csv_chunk
from .observability import log_state_change, setup_logging
from .source import DataSourceClient
from .tracing import SpanKind, Status, StatusCode, setup_tracing, tracer

log = setup_logging("export-worker")
setup_tracing("export-worker")

WORKER_REGISTRY = CollectorRegistry()
QUEUE_DEPTH = Gauge(
    "export_queue_depth",
    "Cantidad de trabajos de exportación en estado queued",
    registry=WORKER_REGISTRY,
)
JOB_DURATION = Histogram(
    "export_job_duration_seconds",
    "Duración de los trabajos de exportación en segundos",
    buckets=DURATION_BUCKETS,
    registry=WORKER_REGISTRY,
)
JOBS_PROCESSED = Counter(
    "export_jobs_processed_total",
    "Cantidad de trabajos procesados por este worker y resultado",
    ["worker_id", "outcome"],
    registry=WORKER_REGISTRY,
)


async def _start_ops_server(port: int, ready_fn) -> asyncio.Server:
    """Servidor HTTP mínimo para /healthz, /readyz y /metrics del worker."""
    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=2.0)
        except Exception:  # noqa: BLE001
            writer.close()
            return
        try:
            first_line = raw.split(b"\r\n", 1)[0].decode("latin-1", errors="ignore")
            parts = first_line.split(" ")
            path = parts[1].split("?", 1)[0] if len(parts) >= 2 else "/"
            if path == "/healthz":
                status = "200 OK"
                ctype = "application/json"
                body = b'{"status":"ok"}'
            elif path == "/readyz":
                ok = await ready_fn()
                status = "200 OK" if ok else "503 Service Unavailable"
                ctype = "application/json"
                body = b'{"status":"ready"}' if ok else b'{"status":"not_ready"}'
            elif path == "/metrics":
                status = "200 OK"
                ctype = CONTENT_TYPE_LATEST
                body = generate_latest(WORKER_REGISTRY)
            else:
                status = "404 Not Found"
                ctype = "application/json"
                body = b'{"error":"not_found"}'

            header = (
                f"HTTP/1.1 {status}\r\n"
                f"Content-Type: {ctype}\r\n"
                f"Content-Length: {len(body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(header + body)
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass

    server = await asyncio.start_server(handle_client, "0.0.0.0", port)
    log.info("endpoint operativo de export-worker escuchando en puerto %s", port)
    return server


async def _export_to_tmp(
    source: DataSourceClient,
    job: dict[str, Any],
    tmp_path: Path,
) -> int:
    """Obtiene páginas del origen de datos y escribe progresivamente el archivo temporal."""
    params = job.get("params") or {}
    resource = job["resource"]
    fmt = job["format"]
    page_size = int(params.get("page_size", 25))
    max_pages = int(params.get("max_pages", 4))
    owner_id = params.get("owner_id")
    date_from = params.get("from")
    date_to = params.get("to")

    total_rows = 0
    fieldnames: list[str] | None = None
    first_json_item = True

    with open(tmp_path, "w", encoding="utf-8", newline="") as out:
        if fmt == "json":
            out.write("[\n")
        for page in range(1, max_pages + 1):
            rows, has_more = await source.fetch_page(
                resource=resource,
                page=page,
                page_size=page_size,
                owner_id=owner_id,
                date_from=date_from,
                date_to=date_to,
            )
            if rows:
                if fmt == "csv":
                    if fieldnames is None:
                        fieldnames = list(rows[0].keys())
                        out.write(format_csv_chunk(rows, fieldnames, write_header=True))
                    else:
                        out.write(format_csv_chunk(rows, fieldnames, write_header=False))
                else:
                    for row in rows:
                        if not first_json_item:
                            out.write(",\n")
                        out.write(json.dumps(row, ensure_ascii=False, default=str))
                        first_json_item = False
                total_rows += len(rows)
                out.flush()
            if not has_more:
                break
        if fmt == "csv" and fieldnames is None:
            out.write("id,resource,name,owner_id\n")
        elif fmt == "json":
            out.write("\n]\n")
        out.flush()

    return total_rows


async def process_job(
    repo: ExportRepository,
    source: DataSourceClient,
    job: dict[str, Any],
    worker_id: str,
) -> None:
    job_uuid: uuid.UUID = job["id"]
    job_id_str = str(job_uuid)
    attempt = int(job["attempt_count"])
    fmt = str(job["format"])
    tmp_path, final_path = export_paths(settings.export_dir, job_id_str, attempt, fmt)

    start = time.perf_counter()
    abort_reason: str | None = None

    with tracer.start_as_current_span(
        "export-worker: procesar trabajo",
        kind=SpanKind.CONSUMER,
        attributes={"export.job_id": job_id_str, "export.worker_id": worker_id, "export.attempt": attempt},
    ) as span:
        work_task = asyncio.create_task(_export_to_tmp(source, job, tmp_path))

        async def monitor() -> None:
            nonlocal abort_reason
            last_heartbeat = time.perf_counter()
            while not work_task.done():
                await asyncio.sleep(settings.worker_cancel_poll_seconds)
                if work_task.done():
                    break
                now = time.perf_counter()
                renew = (now - last_heartbeat) >= settings.worker_heartbeat_seconds
                status = await repo.check_and_heartbeat(
                    job_id=job_uuid,
                    worker_id=worker_id,
                    attempt=attempt,
                    lease_seconds=settings.worker_lease_seconds,
                    renew_lease=renew,
                )
                if renew and status == "ok":
                    last_heartbeat = now
                if status == "cancel":
                    abort_reason = "cancelled"
                    work_task.cancel()
                    return
                if status == "lost_lease":
                    abort_reason = "lost_lease"
                    work_task.cancel()
                    return

        monitor_task = asyncio.create_task(monitor())
        try:
            row_count = await work_task
        except asyncio.CancelledError:
            if abort_reason == "cancelled":
                await repo.mark_cancelled(
                    job_id=job_uuid,
                    worker_id=worker_id,
                    attempt=attempt,
                    tmp_path=tmp_path,
                    final_path=final_path,
                )
                JOBS_PROCESSED.labels(worker_id=worker_id, outcome="cancelled").inc()
                log_state_change(
                    log,
                    job_id=job_id_str,
                    worker_id=worker_id,
                    from_status="running",
                    to_status="cancelled",
                    attempt=attempt,
                    detail="cancelación cooperativa aplicada sin archivo final",
                )
                return
            if abort_reason == "lost_lease":
                _safe_unlink(tmp_path)
                log.warning(
                    "lease perdido; se aborta trabajo %s",
                    job_id_str,
                    extra={"extra_fields": {"job_id": job_id_str, "worker_id": worker_id, "attempt": attempt}},
                )
                return
            # Cancelación externa del proceso (SIGTERM): limpiar temporal y dejar que otro worker retome
            _safe_unlink(tmp_path)
            raise
        except Exception as exc:  # noqa: BLE001
            duration = time.perf_counter() - start
            JOB_DURATION.observe(duration)
            await repo.mark_failed(
                job_id=job_uuid,
                worker_id=worker_id,
                attempt=attempt,
                error_message=str(exc),
                duration_seconds=duration,
                tmp_path=tmp_path,
            )
            JOBS_PROCESSED.labels(worker_id=worker_id, outcome="failed").inc()
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            log_state_change(
                log,
                job_id=job_id_str,
                worker_id=worker_id,
                from_status="running",
                to_status="failed",
                attempt=attempt,
                detail=str(exc),
            )
            return
        finally:
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass

        duration = time.perf_counter() - start
        outcome = await repo.complete_job_atomically(
            job_id=job_uuid,
            worker_id=worker_id,
            attempt=attempt,
            tmp_path=tmp_path,
            final_path=final_path,
            row_count=row_count,
            duration_seconds=duration,
        )
        if outcome == "done":
            JOB_DURATION.observe(duration)
            JOBS_PROCESSED.labels(worker_id=worker_id, outcome="done").inc()
            log_state_change(
                log,
                job_id=job_id_str,
                worker_id=worker_id,
                from_status="running",
                to_status="done",
                attempt=attempt,
                detail=f"rows={row_count} duration_s={duration:.3f}",
            )
        elif outcome == "cancelled":
            JOBS_PROCESSED.labels(worker_id=worker_id, outcome="cancelled").inc()
            log_state_change(
                log,
                job_id=job_id_str,
                worker_id=worker_id,
                from_status="running",
                to_status="cancelled",
                attempt=attempt,
                detail="cancelación detectada al confirmar trabajo",
            )
        else:
            log.warning(
                "fencing rechazó confirmación del trabajo %s",
                job_id_str,
                extra={"extra_fields": {"job_id": job_id_str, "worker_id": worker_id, "attempt": attempt}},
            )


def _cleanup_orphan_tmps(job_id_str: str) -> None:
    pattern = str(Path(settings.export_dir) / f"{job_id_str}.*.tmp")
    for path in glob.glob(pattern):
        _safe_unlink(path)


async def run_worker() -> None:
    worker_id = settings.resolved_worker_id()
    os.makedirs(settings.export_dir, exist_ok=True)

    # Reintentar conexión inicial hasta que export-db acepte conexiones
    repo: ExportRepository | None = None
    while repo is None:
        try:
            repo = await ExportRepository.connect(settings.database_url, min_size=1, max_size=4)
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "esperando export-db: %s",
                exc,
                extra={"extra_fields": {"worker_id": worker_id}},
            )
            await asyncio.sleep(1.0)

    source = DataSourceClient(
        monolith_url=settings.monolith_url,
        email=settings.svc_email,
        password=settings.svc_password,
        timeout=settings.monolith_timeout_seconds,
        verify_tls=settings.monolith_verify_tls,
        calendar_svc_url=settings.calendar_svc_url,
    )

    ops_server = await _start_ops_server(settings.worker_metrics_port, repo.ping)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    log.info(
        "export-worker iniciado",
        extra={
            "extra_fields": {
                "worker_id": worker_id,
                "lease_seconds": settings.worker_lease_seconds,
                "heartbeat_seconds": settings.worker_heartbeat_seconds,
                "cancel_poll_seconds": settings.worker_cancel_poll_seconds,
            }
        },
    )

    try:
        while not stop_event.is_set():
            try:
                reaped = await repo.reap_expired_cancelled()
                for item in reaped:
                    jid = str(item["id"])
                    _cleanup_orphan_tmps(jid)
                    log_state_change(
                        log,
                        job_id=jid,
                        worker_id=worker_id,
                        from_status="running",
                        to_status="cancelled",
                        attempt=item.get("attempt_count"),
                        detail=f"lease expirado con cancelación pendiente (prev_worker={item.get('prev_worker_id')})",
                    )

                QUEUE_DEPTH.set(await repo.get_queue_depth())

                claimed = await repo.claim_next_job(worker_id, settings.worker_lease_seconds)
                if claimed is None:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=settings.worker_poll_seconds)
                    except asyncio.TimeoutError:
                        pass
                    continue

                job, reclaimed = claimed
                QUEUE_DEPTH.set(await repo.get_queue_depth())
                if reclaimed:
                    log_state_change(
                        log,
                        job_id=str(job["id"]),
                        worker_id=worker_id,
                        from_status="running",
                        to_status="running",
                        attempt=job["attempt_count"],
                        detail=f"trabajo retomado tras expiración de lease de {job.get('prev_worker_id')}",
                    )
                else:
                    log_state_change(
                        log,
                        job_id=str(job["id"]),
                        worker_id=worker_id,
                        from_status="queued",
                        to_status="running",
                        attempt=job["attempt_count"],
                    )

                await process_job(repo, source, job, worker_id)
                QUEUE_DEPTH.set(await repo.get_queue_depth())
            except asyncio.CancelledError:
                break
            except Exception as exc:  # noqa: BLE001
                log.error(
                    "error en ciclo del worker: %s",
                    exc,
                    extra={"extra_fields": {"worker_id": worker_id}},
                )
                await asyncio.sleep(1.0)
    finally:
        ops_server.close()
        await ops_server.wait_closed()
        await source.close()
        await repo.close()
        log.info("export-worker detenido", extra={"extra_fields": {"worker_id": worker_id}})


if __name__ == "__main__":
    asyncio.run(run_worker())

