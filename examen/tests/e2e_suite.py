#!/usr/bin/env python3
"""Suite E2E de la Variante D (T1-T4 y R5).

Usa únicamente la biblioteca estándar de Python 3 y Docker CLI.
Genera:
  - resultados/junit-e2e.xml
  - resultados/verificacion.json
"""
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://127.0.0.1:18080").rstrip("/")
METRICS_URL = os.getenv("EXPORT_SVC_METRICS_URL", "http://127.0.0.1:18006/metrics")
COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT", "examen-e2e")
COMPOSE_FILE = os.getenv("COMPOSE_FILE", "examen/docker-compose.e2e.yml")
OUT_DIR = Path(os.getenv("RESULTADOS_DIR", "resultados"))
T2_JOBS = int(os.getenv("T2_JOBS", "30"))
T3_MAX_RECOVERY_S = float(os.getenv("T3_MAX_RECOVERY_S", "30.0"))
T4_MAX_CANCEL_S = float(os.getenv("T4_MAX_CANCEL_S", "2.0"))


def http_req(
    method: str,
    url: str,
    *,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict[str, str], str]:
    req_headers = dict(headers or {})
    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, resp_headers, raw
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        resp_headers = {k.lower(): v for k, v in err.headers.items()}
        return err.code, resp_headers, raw


def http_json(
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], dict[str, Any]]:
    code, resp_headers, raw = http_req(method, f"{GATEWAY_URL}{path}", body=body, headers=headers)
    parsed = json.loads(raw) if raw.strip() else {}
    return code, resp_headers, parsed


def run_cmd(args: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True, text=True, check=check)


def compose_cmd(*extra: str, check: bool = True) -> subprocess.CompletedProcess:
    return run_cmd(
        ["docker", "compose", "-p", COMPOSE_PROJECT, "-f", COMPOSE_FILE, *extra],
        check=check,
    )


def list_running_workers() -> dict[str, str]:
    """Devuelve mapa {worker_id: container_id} de las réplicas activas de export-worker."""
    res = compose_cmd("ps", "-q", "--status", "running", "export-worker")
    cids = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    workers: dict[str, str] = {}
    for cid in cids:
        hostname = run_cmd(["docker", "inspect", "--format", "{{.Config.Hostname}}", cid]).stdout.strip()
        workers[f"worker-{hostname}"] = cid
    return workers


def wait_for_status(job_id: str, target_statuses: set[str], timeout_s: float = 60.0, poll_s: float = 0.15) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        code, _, data = http_json("GET", f"/v2/exports/{job_id}")
        if code == 200:
            last = data
            if data.get("status") in target_statuses:
                return data
        time.sleep(poll_s)
    raise AssertionError(
        f"timeout ({timeout_s}s) esperando estado {target_statuses} para job {job_id}; último estado: {last}"
    )


def test_t1_idempotency() -> str:
    """T1 (R1): misma Idempotency-Key + mismo cuerpo -> mismo job_id; cuerpo distinto -> 422."""
    key = f"t1-idem-{uuid.uuid4()}"
    body1 = {"resource": "outfits", "format": "csv", "owner_id": 1, "max_pages": 2}
    body1_reordered = {"max_pages": 2, "owner_id": 1, "format": "csv", "resource": "outfits"}
    body_diff = {"resource": "outfits", "format": "json", "owner_id": 1, "max_pages": 2}

    c1, h1, j1 = http_json("POST", "/v2/exports", body=body1, headers={"Idempotency-Key": key})
    assert c1 == 202, f"esperado 202 en primer POST, obtenido {c1}: {j1}"
    assert "x-request-id" in h1, "falta cabecera X-Request-ID del gateway"
    job_id_1 = j1["job_id"]

    c2, h2, j2 = http_json("POST", "/v2/exports", body=body1_reordered, headers={"Idempotency-Key": key})
    assert c2 == 202, f"esperado 202 en replay idempotente, obtenido {c2}: {j2}"
    assert j2["job_id"] == job_id_1, f"se esperaba mismo job_id={job_id_1}, obtenido {j2['job_id']}"
    assert h2.get("idempotency-replayed") == "true", f"falta Idempotency-Replayed=true (headers={h2})"

    c3, _, j3 = http_json("POST", "/v2/exports", body=body_diff, headers={"Idempotency-Key": key})
    assert c3 == 422, f"esperado 422 con misma clave y distinto cuerpo, obtenido {c3}: {j3}"

    wait_for_status(job_id_1, {"done"}, timeout_s=30.0)
    return f"Idempotency-Key={key}: replay devolvió mismo job_id={job_id_1} y cuerpo distinto respondió 422"


def test_t2_parallel_workers_no_duplicates() -> str:
    """T2 (R2): 30 trabajos con 3 workers terminan en done y ningún job_id se procesa dos veces."""
    workers = list_running_workers()
    assert len(workers) == 3, f"se esperaban 3 réplicas de export-worker activas, encontradas {len(workers)}: {workers}"

    def submit(idx: int) -> str:
        fmt = "csv" if idx % 2 == 0 else "json"
        code, _, data = http_json(
            "POST",
            "/v2/exports",
            body={"resource": "outfits", "format": fmt, "owner_id": (idx % 5) + 1, "max_pages": 4, "page_size": 25},
        )
        assert code == 202, f"falló POST #{idx}: HTTP {code} {data}"
        return data["job_id"]

    t0 = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        job_ids = list(pool.map(submit, range(T2_JOBS)))

    assert len(set(job_ids)) == T2_JOBS, "se generaron job_id duplicados al encolar"

    results: list[dict[str, Any]] = []
    for jid in job_ids:
        results.append(wait_for_status(jid, {"done", "failed", "cancelled"}, timeout_s=90.0))
    elapsed = time.monotonic() - t0

    worker_counts: dict[str, int] = {}
    for job in results:
        jid = job["job_id"]
        assert job["status"] == "done", f"job {jid} terminó en {job['status']} (error={job.get('error')})"
        assert job["attempt_count"] == 1, f"job {jid} tuvo attempt_count={job['attempt_count']} != 1"
        execs = job.get("executions") or []
        assert len(execs) == 1, f"job {jid} se ejecutó {len(execs)} veces: {execs}"
        assert execs[0]["outcome"] == "done", f"ejecución de {jid} no terminó en done: {execs}"
        wid = execs[0]["worker_id"]
        worker_counts[wid] = worker_counts.get(wid, 0) + 1

    assert len(worker_counts) == 3, (
        f"se esperaba trabajo distribuido entre los 3 workers, pero solo participaron {worker_counts}"
    )

    # Verificar descarga real de una muestra
    dl_code, _, dl_body = http_req("GET", f"{GATEWAY_URL}/v2/exports/{job_ids[0]}/download")
    assert dl_code == 200 and len(dl_body.strip()) > 20, f"descarga inválida: HTTP {dl_code}"

    return (
        f"{T2_JOBS}/{T2_JOBS} trabajos en done en {elapsed:.2f}s sin duplicados "
        f"(attempt_count=1); distribución por worker={worker_counts}"
    )


def test_t3_worker_crash_recovery() -> str:
    """T3 (R3): matar un worker con un trabajo en running -> otro lo completa en <= 30 s."""
    workers = list_running_workers()
    assert len(workers) >= 2, f"se requieren al menos 2 workers activos para T3, hay {len(workers)}"

    code, _, created = http_json(
        "POST",
        "/v2/exports",
        body={"resource": "outfits", "format": "csv", "max_pages": 70, "page_size": 25},
    )
    assert code == 202, f"falló POST para T3: HTTP {code} {created}"
    job_id = created["job_id"]

    running = wait_for_status(job_id, {"running"}, timeout_s=15.0, poll_s=0.1)
    original_worker = running["worker_id"]
    assert original_worker in workers, f"worker_id={original_worker} no coincide con contenedores activos {workers}"

    cid_to_kill = workers[original_worker]
    kill_started = time.monotonic()
    run_cmd(["docker", "kill", cid_to_kill])

    completed = wait_for_status(job_id, {"done", "failed"}, timeout_s=T3_MAX_RECOVERY_S + 5.0, poll_s=0.25)
    recovery_s = time.monotonic() - kill_started

    assert completed["status"] == "done", f"job {job_id} no terminó en done tras caída: {completed}"
    assert recovery_s <= T3_MAX_RECOVERY_S, (
        f"recuperación tardó {recovery_s:.2f}s (> {T3_MAX_RECOVERY_S}s)"
    )
    assert completed["worker_id"] != original_worker, (
        f"el trabajo fue terminado por el mismo worker_id={original_worker}"
    )
    execs = completed.get("executions") or []
    assert len(execs) >= 2, f"se esperaban >=2 intentos registrados en executions: {execs}"
    assert execs[0]["worker_id"] == original_worker and execs[0]["outcome"] == "expired", (
        f"primer intento debería figurar expired para {original_worker}: {execs}"
    )
    assert execs[-1]["worker_id"] == completed["worker_id"] and execs[-1]["outcome"] == "done", (
        f"último intento debería figurar done: {execs}"
    )

    dl_code, _, dl_body = http_req("GET", f"{GATEWAY_URL}/v2/exports/{job_id}/download")
    assert dl_code == 200 and len(dl_body.strip()) > 20, f"archivo tras recuperación inválido: HTTP {dl_code}"

    # Restaurar 3 réplicas para dejar la topología intacta
    compose_cmd("up", "-d", "--no-recreate", "--scale", "export-worker=3", "--wait")

    return (
        f"worker muerto={original_worker}, retomado y completado por {completed['worker_id']} "
        f"en {recovery_s:.2f}s (límite <= {T3_MAX_RECOVERY_S:.0f}s)"
    )


def test_t4_cancel_running_queued_and_done_409() -> str:
    """T4 (R4): cancelar running -> cancelled <= 2 s sin archivo; queued -> inmediato; done -> 409."""
    # 1) Cancelar un trabajo en running en <= 2 s y sin archivo en disco
    c_run, _, created_run = http_json(
        "POST",
        "/v2/exports",
        body={"resource": "outfits", "format": "csv", "max_pages": 90, "page_size": 25},
    )
    assert c_run == 202
    run_id = created_run["job_id"]
    wait_for_status(run_id, {"running"}, timeout_s=15.0, poll_s=0.1)

    t0 = time.monotonic()
    del_code, _, _ = http_json("DELETE", f"/v2/exports/{run_id}")
    assert del_code in (200, 202), f"esperado 200/202 al cancelar running, obtenido {del_code}"
    cancelled = wait_for_status(run_id, {"cancelled", "done"}, timeout_s=10.0, poll_s=0.1)
    cancel_s = time.monotonic() - t0

    assert cancelled["status"] == "cancelled", f"job {run_id} no quedó cancelled: {cancelled}"
    assert cancel_s <= T4_MAX_CANCEL_S, f"cancelación tardó {cancel_s:.2f}s (> {T4_MAX_CANCEL_S}s)"
    assert cancelled.get("download_url") is None, "download_url debe ser null en un trabajo cancelled"

    dl_code, _, _ = http_req("GET", f"{GATEWAY_URL}/v2/exports/{run_id}/download")
    assert dl_code in (404, 409), f"descarga de trabajo cancelado debería dar 404/409, dio {dl_code}"

    # Comprobar directamente en el volumen compartido que no se produjo ningún archivo (ni .tmp ni final)
    svc_cid = compose_cmd("ps", "-q", "export-svc").stdout.strip().splitlines()[0]
    ls_res = run_cmd(
        ["docker", "exec", svc_cid, "sh", "-c", f"ls /data/exports/{run_id}* 2>/dev/null || true"]
    )
    assert ls_res.stdout.strip() == "", f"se encontraron archivos residuales para job cancelado: {ls_res.stdout}"

    # 2) Cancelar un trabajo en done -> 409 Conflict
    c_done, _, created_done = http_json(
        "POST",
        "/v2/exports",
        body={"resource": "outfits", "format": "csv", "max_pages": 1, "page_size": 10},
    )
    assert c_done == 202
    done_id = created_done["job_id"]
    wait_for_status(done_id, {"done"}, timeout_s=20.0, poll_s=0.15)
    del_done_code, _, del_done_body = http_json("DELETE", f"/v2/exports/{done_id}")
    assert del_done_code == 409, f"cancelar trabajo done debe responder 409, dio {del_done_code}: {del_done_body}"

    # 3) Cancelar un trabajo en queued -> cancelled de inmediato (200)
    # Encolar 6 trabajos largos con 3 workers asegura que los últimos quedan en queued
    batch_ids = []
    for _ in range(6):
        cb, _, jb = http_json(
            "POST",
            "/v2/exports",
            body={"resource": "outfits", "format": "csv", "max_pages": 40, "page_size": 25},
        )
        assert cb == 202
        batch_ids.append(jb["job_id"])

    queued_target = batch_ids[-1]
    del_q_code, _, del_q_body = http_json("DELETE", f"/v2/exports/{queued_target}")
    assert del_q_code == 200 and del_q_body.get("status") == "cancelled", (
        f"cancelar queued debía devolver 200 y status=cancelled inmediato; dio {del_q_code} {del_q_body}"
    )

    # Cancelar los restantes del lote para no dejar trabajo pendiente
    for bid in batch_ids[:-1]:
        http_json("DELETE", f"/v2/exports/{bid}")
    for bid in batch_ids[:-1]:
        wait_for_status(bid, {"cancelled", "done"}, timeout_s=15.0, poll_s=0.15)

    return (
        f"running->cancelled en {cancel_s:.2f}s (<= {T4_MAX_CANCEL_S:.0f}s) sin archivo en disco; "
        f"queued->cancelled inmediato (200); done->409 verificado"
    )


def test_r5_observability() -> str:
    """R5: métricas export_queue_depth y histograma export_job_duration_seconds; logs JSON con worker_id y job_id."""
    code, _, metrics_text = http_req("GET", METRICS_URL)
    assert code == 200, f"GET {METRICS_URL} devolvió {code}"
    assert re.search(r"^export_queue_depth\s+[0-9.]+", metrics_text, re.MULTILINE), (
        "falta métrica export_queue_depth en /metrics de export-svc"
    )
    assert "export_job_duration_seconds_bucket" in metrics_text, (
        "falta histograma export_job_duration_seconds_bucket en /metrics de export-svc"
    )
    count_match = re.search(r"^export_job_duration_seconds_count\s+([0-9.]+)", metrics_text, re.MULTILINE)
    assert count_match and float(count_match.group(1)) > 0, (
        f"export_job_duration_seconds_count debe ser > 0; metrics:\n{metrics_text}"
    )
    dur_count = float(count_match.group(1))

    # También comprobar /metrics de una réplica de export-worker
    workers = list_running_workers()
    assert workers, "no hay réplicas activas de export-worker para verificar /metrics"
    first_cid = next(iter(workers.values()))
    w_metrics = run_cmd([
        "docker", "exec", first_cid, "python", "-c",
        "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8001/metrics', timeout=3).read().decode())",
    ]).stdout
    assert "export_queue_depth" in w_metrics and "export_job_duration_seconds_bucket" in w_metrics, (
        "faltan métricas en /metrics de export-worker"
    )

    # Verificar logs JSON con worker_id y job_id en cada cambio de estado
    logs_raw = compose_cmd("logs", "--no-log-prefix", "export-svc", "export-worker").stdout
    state_events: list[dict[str, Any]] = []
    for line in logs_raw.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if entry.get("event") == "job_state_change":
            state_events.append(entry)

    assert len(state_events) >= 10, f"pocos eventos de cambio de estado en logs JSON ({len(state_events)})"
    for ev in state_events:
        assert ev.get("job_id"), f"log sin job_id: {ev}"
        assert ev.get("worker_id"), f"log sin worker_id: {ev}"

    transitions = {(ev.get("from_status"), ev.get("to_status")) for ev in state_events}
    for expected in (("none", "queued"), ("queued", "running"), ("running", "done"), ("running", "cancelled")):
        assert expected in transitions, f"falta transición {expected} en logs JSON; observadas={transitions}"

    return (
        f"/metrics expone export_queue_depth y export_job_duration_seconds (count={dur_count:.0f}); "
        f"{len(state_events)} logs JSON de cambio de estado con worker_id y job_id"
    )


def write_junit(results: list[dict[str, Any]], path: Path) -> None:
    failures = sum(1 for r in results if not r["ok"])
    total_time = sum(r["duration"] for r in results)
    testsuites = ET.Element("testsuites")
    suite = ET.SubElement(
        testsuites,
        "testsuite",
        name="examen-variante-D-e2e",
        tests=str(len(results)),
        failures=str(failures),
        errors="0",
        time=f"{total_time:.3f}",
    )
    for r in results:
        tc = ET.SubElement(
            suite,
            "testcase",
            classname="variante_d.e2e",
            name=r["name"],
            time=f"{r['duration']:.3f}",
        )
        if not r["ok"]:
            fail = ET.SubElement(tc, "failure", message=r["detail"])
            fail.text = r["detail"]
    tree = ET.ElementTree(testsuites)
    ET.indent(tree, space="  ")
    tree.write(path, encoding="utf-8", xml_declaration=True)


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    tests = [
        ("R1", "T1_idempotency_key", test_t1_idempotency),
        ("R2", "T2_parallel_workers_no_duplicates", test_t2_parallel_workers_no_duplicates),
        ("R3", "T3_worker_crash_recovery", test_t3_worker_crash_recovery),
        ("R4", "T4_cancel_running_queued_done", test_t4_cancel_running_queued_and_done_409),
        ("R5", "T5_observability_metrics_and_logs", test_r5_observability),
    ]

    junit_rows: list[dict[str, Any]] = []
    verificacion: list[dict[str, str]] = []
    all_ok = True

    for req_id, name, fn in tests:
        print(f"==> Ejecutando {name} ({req_id})...", flush=True)
        t0 = time.monotonic()
        try:
            detail = fn()
            ok = True
            print(f"    PASS [{req_id}] {detail}", flush=True)
        except Exception as exc:  # noqa: BLE001
            ok = False
            all_ok = False
            detail = f"{type(exc).__name__}: {exc}"
            print(f"    FAIL [{req_id}] {detail}", file=sys.stderr, flush=True)
        dur = time.monotonic() - t0
        junit_rows.append({"id": req_id, "name": name, "ok": ok, "detail": detail, "duration": dur})
        verificacion.append({
            "id": req_id,
            "resultado": "pasa" if ok else "falla",
            "detalle": detail,
        })

    verif_path = OUT_DIR / "verificacion.json"
    verif_path.write_text(json.dumps(verificacion, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    junit_path = OUT_DIR / "junit-e2e.xml"
    write_junit(junit_rows, junit_path)

    print(f"\nEscritos {verif_path} y {junit_path}", flush=True)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
