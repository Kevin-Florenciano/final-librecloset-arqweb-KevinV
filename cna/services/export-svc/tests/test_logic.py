"""Pruebas unitarias de lógica pura de export-svc (sin red ni base de datos)."""
from datetime import datetime, timezone
from pathlib import Path

import pytest

from app.logic import (
    ValidationError,
    canonical_body_hash,
    export_paths,
    format_csv_chunk,
    serialize_job,
    validate_export_request,
)


def test_canonical_body_hash_ignora_orden_de_claves():
    h1 = canonical_body_hash({"resource": "outfits", "format": "csv", "owner_id": 1})
    h2 = canonical_body_hash({"owner_id": 1, "format": "csv", "resource": "outfits"})
    assert h1 == h2


def test_canonical_body_hash_detecta_cuerpo_distinto():
    h1 = canonical_body_hash({"resource": "outfits", "format": "csv"})
    h2 = canonical_body_hash({"resource": "outfits", "format": "json"})
    h3 = canonical_body_hash({"resource": "outfits", "format": "csv", "owner_id": 2})
    assert h1 != h2
    assert h1 != h3


def test_validate_export_request_valores_por_defecto():
    params = validate_export_request({})
    assert params["resource"] == "outfits"
    assert params["format"] == "csv"
    assert params["page_size"] == 25
    assert params["max_pages"] == 4


def test_validate_export_request_rechaza_parametros_invalidos():
    with pytest.raises(ValidationError):
        validate_export_request({"resource": "invalido"})
    with pytest.raises(ValidationError):
        validate_export_request({"format": "xlsx"})
    with pytest.raises(ValidationError):
        validate_export_request({"page_size": 0})
    with pytest.raises(ValidationError):
        validate_export_request({"max_pages": True})
    with pytest.raises(ValidationError):
        validate_export_request({"from": "2026-12-10", "to": "2026-12-01"})


def test_export_paths_separa_temporal_y_final():
    tmp_p, final_p = export_paths("/data/exports", "abc-123", 2, "csv")
    assert tmp_p == Path("/data/exports/abc-123.2.tmp")
    assert final_p == Path("/data/exports/abc-123.csv")


def test_format_csv_chunk():
    rows = [{"id": 1, "name": "Casual"}, {"id": 2, "name": "Formal"}]
    text = format_csv_chunk(rows, ["id", "name"], write_header=True)
    assert text == "id,name\n1,Casual\n2,Formal\n"
    chunk2 = format_csv_chunk([{"id": 3, "name": "Sport"}], ["id", "name"], write_header=False)
    assert chunk2 == "3,Sport\n"


def test_serialize_job_solo_expone_download_url_en_done():
    now = datetime(2026, 12, 1, 21, 0, tzinfo=timezone.utc)
    base = {
        "id": "2a5f6f70-8d91-4f4c-b9f4-9c4412c09d11",
        "status": "cancelled",
        "resource": "outfits",
        "format": "csv",
        "worker_id": "worker-1",
        "attempt_count": 1,
        "cancel_requested": True,
        "file_path": "/data/exports/2a5f6f70-8d91-4f4c-b9f4-9c4412c09d11.csv",
        "created_at": now,
    }
    assert serialize_job(base)["download_url"] is None

    done_row = dict(base, status="done", cancel_requested=False)
    assert serialize_job(done_row)["download_url"] == "/v2/exports/2a5f6f70-8d91-4f4c-b9f4-9c4412c09d11/download"

