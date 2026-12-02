"""Funciones puras de validación, hash canónico de idempotencia y serialización."""
import csv
import hashlib
import io
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

VALID_RESOURCES = ("outfits", "calendar", "wardrobe")
VALID_FORMATS = ("csv", "json")
VALID_STATUSES = ("queued", "running", "done", "cancelled", "failed")
TERMINAL_STATUSES = ("done", "cancelled", "failed")

DURATION_BUCKETS: tuple[float, ...] = (
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
)


class ValidationError(Exception):
    """Error de validación de parámetros de entrada (HTTP 400)."""


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def canonical_body_hash(raw_body: dict[str, Any] | None) -> str:
    """Devuelve SHA-256 del cuerpo JSON normalizado (orden de claves determinístico)."""
    payload = {} if raw_body is None else raw_body
    serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def validate_export_request(raw_body: Any) -> dict[str, Any]:
    """Valida y normaliza el cuerpo de POST /v2/exports."""
    if raw_body is None:
        raw: dict[str, Any] = {}
    elif isinstance(raw_body, dict):
        raw = dict(raw_body)
    else:
        raise ValidationError("el cuerpo debe ser un objeto JSON")

    resource = raw.get("resource", "outfits")
    if not isinstance(resource, str) or resource not in VALID_RESOURCES:
        raise ValidationError(f"resource inválido: debe ser uno de {', '.join(VALID_RESOURCES)}")

    fmt = raw.get("format", "csv")
    if not isinstance(fmt, str) or fmt not in VALID_FORMATS:
        raise ValidationError(f"format inválido: debe ser uno de {', '.join(VALID_FORMATS)}")

    page_size = raw.get("page_size", 25)
    if not _is_int(page_size) or page_size < 1 or page_size > 200:
        raise ValidationError("page_size debe ser un entero entre 1 y 200")

    max_pages = raw.get("max_pages", 4)
    if not _is_int(max_pages) or max_pages < 1 or max_pages > 500:
        raise ValidationError("max_pages debe ser un entero entre 1 y 500")

    owner_id = raw.get("owner_id")
    if owner_id is not None and (not _is_int(owner_id) or owner_id < 1):
        raise ValidationError("owner_id debe ser un entero positivo")

    from_str = raw.get("from")
    to_str = raw.get("to")
    parsed_from: date | None = None
    parsed_to: date | None = None
    if from_str is not None:
        if not isinstance(from_str, str):
            raise ValidationError("'from' debe ser una fecha ISO (YYYY-MM-DD)")
        try:
            parsed_from = date.fromisoformat(from_str)
        except ValueError as exc:
            raise ValidationError("'from' debe tener formato YYYY-MM-DD") from exc
    if to_str is not None:
        if not isinstance(to_str, str):
            raise ValidationError("'to' debe ser una fecha ISO (YYYY-MM-DD)")
        try:
            parsed_to = date.fromisoformat(to_str)
        except ValueError as exc:
            raise ValidationError("'to' debe tener formato YYYY-MM-DD") from exc
    if parsed_from and parsed_to and parsed_to < parsed_from:
        raise ValidationError("'to' debe ser igual o posterior a 'from'")

    normalized = dict(raw)
    normalized["resource"] = resource
    normalized["format"] = fmt
    normalized["page_size"] = page_size
    normalized["max_pages"] = max_pages
    if owner_id is not None:
        normalized["owner_id"] = owner_id
    if from_str is not None:
        normalized["from"] = from_str
    if to_str is not None:
        normalized["to"] = to_str
    return normalized


def export_paths(export_dir: str, job_id: str, attempt: int, fmt: str) -> tuple[Path, Path]:
    """Rutas del archivo temporal (por intento) y del archivo final del trabajo."""
    base = Path(export_dir)
    return base / f"{job_id}.{attempt}.tmp", base / f"{job_id}.{fmt}"


def format_csv_chunk(rows: list[dict[str, Any]], fieldnames: list[str], write_header: bool) -> str:
    """Serializa un lote de filas en formato CSV."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore", lineterminator="\n")
    if write_header:
        writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return buf.getvalue()


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def serialize_execution(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "attempt": int(row["attempt"]),
        "worker_id": str(row["worker_id"]),
        "outcome": str(row["outcome"]),
        "started_at": _iso(row.get("started_at")),
        "finished_at": _iso(row.get("finished_at")),
    }


def serialize_job(row: dict[str, Any], executions: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    job_id = str(row["id"])
    status = str(row["status"])
    file_path = row.get("file_path")
    duration = row.get("duration_seconds")
    result: dict[str, Any] = {
        "job_id": job_id,
        "status": status,
        "resource": str(row["resource"]),
        "format": str(row["format"]),
        "worker_id": row.get("worker_id"),
        "attempt_count": int(row.get("attempt_count", 0)),
        "cancel_requested": bool(row.get("cancel_requested", False)),
        "row_count": int(row["row_count"]) if row.get("row_count") is not None else None,
        "duration_seconds": round(float(duration), 4) if duration is not None else None,
        "created_at": _iso(row.get("created_at")),
        "started_at": _iso(row.get("started_at")),
        "finished_at": _iso(row.get("finished_at")),
        "download_url": f"/v2/exports/{job_id}/download" if status == "done" and file_path else None,
        "error": row.get("error"),
    }
    if executions is not None:
        result["executions"] = [serialize_execution(e) for e in executions]
    return result

