#!/usr/bin/env python3
"""Experimento E1 en la VM (Variante D – Parte 4).

Envía una ráfaga de 60 exportaciones contra el gateway HTTPS de la VM, mide
trabajos/minuto, duración p50/p95 y CPU/RAM (docker stats), y permite ejecutar
el escenario de falla matando un worker a mitad de la ráfaga.

Uso desde VM-1:
  python3 examen/scripts/experimento-e1.py --modo 1-worker
  python3 examen/scripts/experimento-e1.py --modo 3-workers
  python3 examen/scripts/experimento-e1.py --modo falla
"""
import argparse
import concurrent.futures
import json
import math
import os
import ssl
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any

API_BASE = os.getenv("API_BASE", "https://api.librecloset.arqweb.test").rstrip("/")
DOCKER_CONTEXT = os.getenv("DOCKER_CONTEXT", "cna-node1")
OUT_DIR = Path(os.getenv("EVIDENCIAS_DIR", "examen/evidencias"))

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE


def http_json(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(f"{API_BASE}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=15) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return err.code, parsed


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return ordered[int(k)]
    return ordered[f] * (c - k) + ordered[c] * (k - f)


def docker_cmd(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker"]
    if DOCKER_CONTEXT:
        cmd.extend(["--context", DOCKER_CONTEXT])
    cmd.extend(args)
    return subprocess.run(cmd, capture_output=True, text=True, check=check)


def sample_docker_stats(stop_evt: threading.Event, samples: list[dict[str, Any]]) -> None:
    while not stop_evt.is_set():
        res = docker_cmd(
            "stats", "--no-stream", "--format",
            "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}",
            check=False,
        )
        if res.returncode == 0:
            ts = datetime.now().isoformat(timespec="seconds")
            for line in res.stdout.splitlines():
                parts = line.split("|")
                if len(parts) != 4:
                    continue
                name, cpu_s, mem_usage, mem_perc = parts
                if "export" not in name:
                    continue
                try:
                    cpu = float(cpu_s.replace("%", "").strip())
                except ValueError:
                    cpu = 0.0
                mem_part = mem_usage.split("/")[0].strip()
                mem_mib = 0.0
                if mem_part.endswith("GiB"):
                    mem_mib = float(mem_part[:-3].strip()) * 1024.0
                elif mem_part.endswith("MiB"):
                    mem_mib = float(mem_part[:-3].strip())
                elif mem_part.endswith("KiB"):
                    mem_mib = float(mem_part[:-3].strip()) / 1024.0
                samples.append({"ts": ts, "name": name, "cpu_pct": cpu, "mem_mib": mem_mib, "mem_perc": mem_perc})
        stop_evt.wait(2.0)


def summarize_stats(samples: list[dict[str, Any]]) -> dict[str, Any]:
    by_name: dict[str, list[dict[str, Any]]] = {}
    for s in samples:
        by_name.setdefault(s["name"], []).append(s)
    summary: dict[str, Any] = {}
    for name, rows in sorted(by_name.items()):
        cpus = [r["cpu_pct"] for r in rows]
        mems = [r["mem_mib"] for r in rows]
        summary[name] = {
            "samples": len(rows),
            "cpu_avg_pct": round(sum(cpus) / len(cpus), 2),
            "cpu_max_pct": round(max(cpus), 2),
            "mem_avg_mib": round(sum(mems) / len(mems), 2),
            "mem_max_mib": round(max(mems), 2),
        }
    return summary


def find_running_workers() -> list[tuple[str, str]]:
    res = docker_cmd("ps", "--filter", "name=export-worker", "--format", "{{.ID}}|{{.Names}}", check=False)
    out = []
    for line in res.stdout.splitlines():
        if "|" in line:
            cid, cname = line.split("|", 1)
            out.append((cid.strip(), cname.strip()))
    return out


def submit_with_retry(idx: int, max_pages: int, page_size: int) -> str:
    payload = {
        "resource": "outfits",
        "format": "csv" if idx % 2 == 0 else "json",
        "owner_id": (idx % 3) + 1,
        "max_pages": max_pages,
        "page_size": page_size,
    }
    for _ in range(15):
        code, data = http_json("POST", "/v2/exports", payload)
        if code == 202 and "job_id" in data:
            return data["job_id"]
        if code == 429:
            time.sleep(0.15)
            continue
        raise RuntimeError(f"POST /v2/exports #{idx} falló con HTTP {code}: {data}")
    raise RuntimeError(f"POST /v2/exports #{idx} superó reintentos por 429")


def main() -> None:
    parser = argparse.ArgumentParser(description="Experimento E1 Variante D (ráfaga de exportaciones)")
    parser.add_argument("--modo", choices=["1-worker", "3-workers", "falla"], required=True)
    parser.add_argument("--cantidad", type=int, default=60)
    parser.add_argument("--max-pages", type=int, default=8)
    parser.add_argument("--page-size", type=int, default=25)
    parser.add_argument("--concurrencia", type=int, default=6)
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stats_samples: list[dict[str, Any]] = []
    stop_stats = threading.Event()
    stats_thread = threading.Thread(target=sample_docker_stats, args=(stop_stats, stats_samples), daemon=True)
    stats_thread.start()

    print(f"=== Experimento E1 [{args.modo}] | {args.cantidad} exportaciones -> {API_BASE} ===")
    print(f"Inicio: {datetime.now().isoformat(timespec='seconds')}")
    t0 = time.monotonic()

    # Envío controlado respetando rate limit del gateway (20 r/s)
    job_ids: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrencia) as pool:
        futs = []
        for i in range(args.cantidad):
            futs.append(pool.submit(submit_with_retry, i, args.max_pages, args.page_size))
            time.sleep(0.06)
        for f in futs:
            job_ids.append(f.result())

    submit_elapsed = time.monotonic() - t0
    print(f"Encolados {len(job_ids)} trabajos en {submit_elapsed:.2f}s")

    killed_info: dict[str, Any] | None = None
    finished: dict[str, dict[str, Any]] = {}

    while len(finished) < len(job_ids):
        for jid in job_ids:
            if jid in finished:
                continue
            code, data = http_json("GET", f"/v2/exports/{jid}")
            if code == 429:
                time.sleep(0.1)
                continue
            if code == 200 and data.get("status") in ("done", "failed", "cancelled"):
                finished[jid] = data

        # En modo falla, matar un worker a mitad de la ráfaga
        if args.modo == "falla" and killed_info is None and len(finished) >= max(5, args.cantidad // 3):
            workers = find_running_workers()
            if workers:
                cid, cname = workers[0]
                kill_ts = datetime.now().isoformat(timespec="seconds")
                docker_cmd("kill", cid, check=True)
                killed_info = {
                    "container_id": cid,
                    "container_name": cname,
                    "killed_at": kill_ts,
                    "completed_before_kill": len(finished),
                }
                print(
                    f"*** FALLA INYECTADA ({kill_ts}): docker kill {cname} ({cid}) "
                    f"con {len(finished)}/{len(job_ids)} trabajos completados ***"
                )

        if len(finished) < len(job_ids):
            time.sleep(0.5)

    total_elapsed = time.monotonic() - t0
    stop_stats.set()
    stats_thread.join(timeout=3.0)

    proc_durations = [
        float(j["duration_seconds"])
        for j in finished.values()
        if j.get("duration_seconds") is not None
    ]
    e2e_durations = []
    for j in finished.values():
        if j.get("created_at") and j.get("finished_at"):
            dt_c = datetime.fromisoformat(j["created_at"])
            dt_f = datetime.fromisoformat(j["finished_at"])
            e2e_durations.append((dt_f - dt_c).total_seconds())

    by_status: dict[str, int] = {}
    by_worker: dict[str, int] = {}
    done_attempts_gt1 = 0
    reclaimed_jobs = 0
    duplicate_done = 0

    for j in finished.values():
        st = j["status"]
        by_status[st] = by_status.get(st, 0) + 1
        wid = j.get("worker_id") or "none"
        by_worker[wid] = by_worker.get(wid, 0) + 1
        execs = j.get("executions") or []
        done_execs = [e for e in execs if e.get("outcome") == "done"]
        if len(done_execs) > 1:
            duplicate_done += 1
        if j.get("attempt_count", 0) > 1:
            done_attempts_gt1 += 1
        if any(e.get("outcome") == "expired" for e in execs):
            reclaimed_jobs += 1

    jobs_per_min = round(len(job_ids) / (total_elapsed / 60.0), 2)
    report = {
        "modo": args.modo,
        "cantidad": args.cantidad,
        "api_base": API_BASE,
        "duracion_total_s": round(total_elapsed, 2),
        "trabajos_por_minuto": jobs_per_min,
        "estados": by_status,
        "distribucion_por_worker": by_worker,
        "duplicados_done": duplicate_done,
        "trabajos_retomados_tras_caida": reclaimed_jobs,
        "trabajos_con_mas_de_un_intento": done_attempts_gt1,
        "procesamiento_p50_s": round(percentile(proc_durations, 50), 3),
        "procesamiento_p95_s": round(percentile(proc_durations, 95), 3),
        "end_to_end_p50_s": round(percentile(e2e_durations, 50), 3),
        "end_to_end_p95_s": round(percentile(e2e_durations, 95), 3),
        "falla_inyectada": killed_info,
        "docker_stats": summarize_stats(stats_samples),
    }

    out_file = OUT_DIR / f"EX-D-E1-{args.modo}.json"
    out_file.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    print("\n=== Resumen Experimento E1 ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"\nGuardado en {out_file}")


if __name__ == "__main__":
    main()

