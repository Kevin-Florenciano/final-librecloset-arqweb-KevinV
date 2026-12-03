# Primer Final – Arquitectura Web (FP-UNA 2026)

## Identificación

| Campo | Valor |
| --- | --- |
| **Estudiante** | Kevin Florenciano |
| **Materia / Examen** | Arquitectura WEB – Primer Final (Examen Práctico Individual) |
| **Docente** | Rodrigo Benítez |
| **Variante elegida** | **Variante D** – Escalado y Control del Procesamiento de Exportaciones |
| **Equipo de origen (TP II)** | Equipo 03 (Libre Closet CNA) |
| **Commit base (TP II)** | `4da644fb6a08de3a8bad42b6c76556483bb0e80c` (`4da644f`) |
| **Rama de entrega** | `Primer-Final-CNA` |
| **Repositorio público** | `https://github.com/Kevin-Florenciano/final-librecloset-arqweb-KevinV` |

---

## Resumen de lo implementado

El proyecto base del TP II (Libre Closet) contaba con `event-bridge`, `calendar-svc` (S1), `wear-stats-svc` (S2) y `weather-svc` (S3), sin un servicio previo de exportaciones. Siguiendo las reglas del examen (*se puede modificar cualquier servicio del TP II, agregar servicios y cambiar el compose, sin modificar el monolito*), se incorporó **`export-svc`** (API HTTP en FastAPI) y **`export-worker`** (consumidor competitivo escalable), respaldados por una base PostgreSQL 16 propia (`export-db`, coherente con ADR-009) y un volumen compartido (`exportfiles`), expuestos por el gateway Nginx en `/v2/exports`.

| Requisito | Estado | Implementación y verificación |
| --- | --- | --- |
| **R1** (`Idempotency-Key` 24 h / `422`) | Completo | `POST /v2/exports` con hash SHA-256 de JSON canónico y lock transaccional `pg_advisory_xact_lock` en `idempotency_keys`. Verificado en unitarias (`test_api.py`) y **T1**. |
| **R2** (`--scale export-worker=3`, sin duplicados) | Completo | Toma atómica `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` en `export-db`, un trabajo a la vez por réplica y tabla auditable `export_job_executions`. Verificado en **T2** (30 trabajos, 3 workers, `attempt_count=1`). |
| **R3** (Recuperación tras muerte de worker ≤ 30 s) | Completo | *Lease* de 8 s en producción (6 s en CI) con *heartbeat* cada 2 s (1.5 s en CI) y *fencing* por `(worker_id, attempt_count)`. Barrido automático de expirados. Verificado en **T3** con `docker kill`. |
| **R4** (`DELETE /v2/exports/{id}`: `queued`, `running` ≤ 2 s, `done` → `409`) | Completo | `queued` pasa a `cancelled` de inmediato (`200`); `running` activa `cancel_requested` (`202`) y el worker sondea cada 0.3 s, aborta, borra `.tmp` sin generar archivo final; `done` responde `409`. Confirmación final bajo `FOR UPDATE` + `os.replace`. Verificado en **T4**. |
| **R5** (Métricas y logs JSON) | Completo | `export_queue_depth` (Gauge) y `export_job_duration_seconds` (Histograma) en `/metrics` de `export-svc` y `export-worker`. Logs JSON estructurados con `worker_id` y `job_id` en cada transición de estado. Verificado en `test_api.py` y **T5 (R5)**. |

---

## Cómo ejecutar

### 1. Pruebas unitarias y de contrato (sin red externa)

```bash
make examen-test
```

Construye la etapa `test` de `cna/services/export-svc/Dockerfile` y ejecuta `pytest` dentro del contenedor con `--network none`, validando lógica pura, endpoints FastAPI (R1/R4/R5) y coherencia del contrato OpenAPI (`examen/contratos/export-svc.openapi.yaml`). Genera `resultados/junit-unit.xml`.

### 2. Pruebas E2E completas (T1–T4 y R5)

```bash
make examen-e2e
```

Levanta el stack autocontenido `examen/docker-compose.e2e.yml` (`export-db`, `monolith-stub` que respeta `/auth/login`, `/outfits`, `/calendar` y `/garments`, `export-svc`, `gateway` Nginx y `--scale export-worker=3`), ejecuta `examen/verificar.sh` (`examen/tests/e2e_suite.py`) y limpia contenedores/volúmenes al finalizar. Genera:
- `resultados/junit-e2e.xml`
- `resultados/verificacion.json`

### 3. Despliegue en la VM y Experimento E1 (Parte 4)

En VM-1, dentro del repositorio:

```bash
cd cna && make up
```

Luego, desde la raíz del repositorio en VM-1:

```bash
bash examen/scripts/experimento-e1.sh
```

El script corre la ráfaga de 60 exportaciones primero con `--scale export-worker=1`, luego con `--scale export-worker=3`, y finalmente con `--scale export-worker=3` inyectando `docker kill` sobre un worker a mitad de la ráfaga, guardando los reportes JSON en `examen/evidencias/EX-D-E1-*.json`.

---

## Decisiones tomadas

Detalle arquitectónico completo en [`examen/adr/ADR-011-coordinacion-workers-export.md`](adr/ADR-011-coordinacion-workers-export.md), contrato en [`examen/contratos/export-svc.openapi.yaml`](contratos/export-svc.openapi.yaml) y diagrama de secuencia en [`examen/diagramas/cancelacion-exportacion.mmd`](diagramas/cancelacion-exportacion.mmd).

1. **PostgreSQL 16 dedicado (`export-db`) como fuente única de verdad**: evita el *dual write* entre broker y base, permite `FOR UPDATE SKIP LOCKED` para toma atómica, idempotencia de 24 h con `pg_advisory_xact_lock`, historial de ejecuciones (`export_job_executions`) y cancelación atómica.
2. **Confirmación final sin condiciones de carrera**: antes de renombrar el archivo temporal (`{job_id}.{attempt}.tmp` → `{job_id}.{ext}`), el worker adquiere `SELECT ... FOR UPDATE` sobre `export_jobs`, verifica *fencing* (`worker_id`, `attempt_count`) y `cancel_requested = FALSE`. Si `DELETE` llegó antes, borra el temporal y marca `cancelled` sin producir archivo; si la confirmación llegó antes, `DELETE` ve `done` y responde `409`.
3. **Cancelación cooperativa en < 1 s**: una corrutina monitora consulta `cancel_requested` cada 0.3 s y cancela inmediatamente la corrutina de descarga/escritura ante una cancelación, garantizando respuesta muy por debajo del límite de 2 s.
4. **Métricas globales y por réplica**: `export-worker` expone `/metrics` en el puerto `8001` (descubierto por Prometheus vía `dns_sd_configs`), y `export-svc` también expone `export_queue_depth` y el histograma `export_job_duration_seconds` agregados desde `export-db` en `:8000/metrics`.

---

## Limitaciones conocidas

1. **Polling sobre PostgreSQL**: los workers ociosos consultan `export-db` cada 250 ms y en ejecución verifican cancelación cada 300 ms / renuevan lease cada 2 s. Escala cómodamente a 1–10 réplicas, pero para decenas o cientos de workers convendría usar `LISTEN/NOTIFY` o un broker dedicado para despertarlos.
2. **Sin *checkpoint* intermedio al retomar tras `SIGKILL`**: cuando un worker muere y su lease expira (~8 s), el nuevo worker reintenta la exportación desde la página 1. Es seguro e idempotente (escribe en `{job_id}.{attempt}.tmp`), pero repite el trabajo previo del intento fallido.
3. **Volumen compartido `exportfiles` acoplado a un solo nodo**: funciona en VM-2 y en CI mediante un volumen Docker local compartido entre `export-svc` y las réplicas de `export-worker`. Para un despliegue multi-nodo (Swarm/Kubernetes) debería migrarse a almacenamiento de objetos (MinIO/S3).
4. **Línea base del TP II para E1**: en el TP II de Libre Closet no existía `export-svc`; la comparación en el Experimento E1 toma como línea base la ejecución con **1 worker** frente a **3 workers**, y la contextualiza además con las mediciones de carga del TP II registradas en `cna/perf/resultados/calendario-10vu.json` (S1 `calendar-svc`: p50 = 1400 ms, p95 = 2567 ms bajo 10 VUs).

---

## Evidencia operativa – Experimento E1 (VM)

Ejecutado el **02/12/2026** desde VM-1 (`admins@librecloset`) contra el gateway HTTPS (`https://api.librecloset.arqweb.test/v2/exports`) hacia VM-2 (`cna-node1`, `192.168.56.11`) usando `examen/scripts/experimento-e1.py` con ráfagas de **60 exportaciones** (`--max-pages 15`). Datos crudos guardados en `examen/evidencias/EX-D-E1-*.json` y capturas con prompt `admins@librecloset` en `examen/evidencias/EX-D-E1-*.png`.

### Tabla comparativa de medición (1 worker vs 3 workers vs falla y referencia TP II)

| Escenario | Completados (`done`) | Duplicados (`done`) | Duración total (s) | Trabajos / min | Proc. p50 / p95 (s) | End-to-end p50 / p95 (s) | Workers CPU prom / pico | Workers RAM total prom / pico | `export-db` CPU / RAM prom |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| TP II ref. (`calendar-svc`, 10 VUs, `cna/perf/resultados/calendario-10vu.json`) | 576 reqs (lectura síncrona) | N/A | 120.0 | 284 req/min | — | 1.400 / 2.567 | — | — | — |
| **E1 – 1 worker** (`EX-D-E1-1-worker.json`) | **60 / 60** (`2ac3919ff2dd`: 60) | **0** | 227.25 | **15.84** | 3.081 / 5.010 | 116.156 / 210.313 | 56.86% / 68.68% | 69.94 / 76.77 MiB | 23.69% / 40.02 MiB |
| **E1 – 3 workers** (`EX-D-E1-3-workers.json`) | **60 / 60** (21 / 19 / 20) | **0** | 109.16 | **32.98** (**2.08×**) | 4.428 / 7.484 | 57.673 / 95.935 | 21.5–51.2% / 93.14% | 157.76 / 164.55 MiB | 26.88% / 46.82 MiB |
| **E1 – 3 workers + `docker kill`** (`EX-D-E1-falla.json`) | **60 / 60** (24 / 22 / 14) | **0** | 120.08 | **29.98** | 4.402 / 6.866 | 57.249 / 105.005 | 14.1–30.7% / 42.51% | 152.15 / 152.49 MiB | 28.98% / 45.64 MiB |

### Análisis de los resultados medidos

1. **Escalado 1 → 3 workers (medición):**
   - El rendimiento pasó de **15.84** a **32.98 trabajos/min** (**2.08×**), reduciendo el tiempo total de la ráfaga de **227.25 s** a **109.16 s** y bajando la latencia *end-to-end* p50/p95 a menos de la mitad (`116.16 s → 57.67 s` en p50; `210.31 s → 95.94 s` en p95).
   - La carga se repartió de manera equilibrada entre las 3 réplicas (**21, 19 y 20** trabajos) sin ningún duplicado (`duplicados_done: 0`, `trabajos_con_mas_de_un_intento: 0`).
   - El aumento moderado del tiempo individual de procesamiento (`p50: 3.081 s → 4.428 s`) y de la RAM agregada de workers (`~70 MiB → ~158 MiB`) refleja la contención real por vCPU de VM-2 y el acceso concurrente al monolito y `export-db`, por lo que el factor de aceleración real es **2.08×** en lugar de 3.0× ideal.
   - Respecto de las mediciones del TP II (`calendar-svc` lectura síncrona p95 = 2.567 s), el procesamiento de exportaciones es un trabajo *batch* asíncrono de mayor peso (~3–5 s por exportación de 15 páginas), desacoplado del tiempo de respuesta HTTP del gateway (`POST /v2/exports` responde `202 Accepted` inmediatamente).

2. **Escenario de falla (`docker kill` a mitad de la ráfaga):**
   - A las `2026-12-02T20:41:23`, con **27/60** trabajos completados, se ejecutó `docker kill vm2-export-worker-2` (`9251f4057519`).
   - El trabajo que ese worker estaba ejecutando en ese instante quedó con su *lease* vencido y fue retomado automáticamente por otra réplica viva (`trabajos_retomados_tras_caida: 1`, `trabajos_con_mas_de_un_intento: 1`).
   - Los **60/60** trabajos finalizaron en estado `done` en **120.08 s** (**29.98 trabajos/min**, apenas +10.9 s respecto a la corrida sana de 3 workers) con **`duplicados_done: 0`**.

