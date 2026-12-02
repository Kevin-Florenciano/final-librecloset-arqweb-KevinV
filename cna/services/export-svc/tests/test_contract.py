"""Pruebas de contrato OpenAPI sin red externa (coherencia entre contrato y FastAPI)."""
import os
from pathlib import Path

import yaml

from app.main import create_app


def _find_spec_path() -> Path:
    env_path = os.getenv("OPENAPI_SPEC_PATH")
    if env_path:
        p = Path(env_path)
        if p.is_file():
            return p
    parents = Path(__file__).resolve().parents
    candidates = [Path("/contracts/export-svc.openapi.yaml")]
    if len(parents) > 4:
        candidates.append(parents[4] / "examen" / "contratos" / "export-svc.openapi.yaml")
    if len(parents) > 3:
        candidates.append(parents[3] / "contracts" / "export-svc.openapi.yaml")
    for path in candidates:
        if path.is_file():
            return path
    raise FileNotFoundError(f"No se encontró export-svc.openapi.yaml en {candidates}")


def test_contrato_openapi_valido_y_completo():
    spec_path = _find_spec_path()
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))

    assert spec["openapi"].startswith("3.1")
    assert spec["info"]["title"]
    paths = spec["paths"]

    # Endpoints obligatorios de la Variante D
    for required_path in (
        "/v2/exports",
        "/v2/exports/{id}",
        "/v2/exports/{id}/download",
        "/healthz",
        "/readyz",
        "/metrics",
    ):
        assert required_path in paths, f"falta ruta {required_path} en OpenAPI"

    # R1: POST /v2/exports con Idempotency-Key y respuesta 422
    post_op = paths["/v2/exports"]["post"]
    param_refs = [p.get("$ref", p.get("name", "")) for p in post_op.get("parameters", [])]
    assert any("IdempotencyKey" in r or r == "Idempotency-Key" for r in param_refs)
    assert "202" in post_op["responses"]
    assert "422" in post_op["responses"]

    # R4: DELETE /v2/exports/{id} con respuestas 200, 202, 404 y 409
    delete_op = paths["/v2/exports/{id}"]["delete"]
    for code in ("200", "202", "404", "409"):
        assert code in delete_op["responses"], f"falta respuesta {code} en DELETE /v2/exports/{{id}}"

    # Coherencia entre rutas implementadas en FastAPI y el contrato OpenAPI
    app = create_app(use_default_registry=False)
    implemented = {
        (route.path.replace("{job_id}", "{id}"), method)
        for route in app.routes
        if hasattr(route, "methods")
        for method in route.methods
        if method in ("GET", "POST", "DELETE", "PUT", "PATCH")
    }
    for path_key, operations in paths.items():
        for method in operations:
            if method.lower() in ("get", "post", "delete", "put", "patch"):
                assert (path_key, method.upper()) in implemented, (
                    f"Operación {method.upper()} {path_key} está en OpenAPI pero no en FastAPI"
                )
