# ADR-011: Coordinación entre workers competidores en export-svc

**Estatus:** Aceptado  
**Fecha:** 2026-12-01  
**Variante:** D – Escalado y Control del Procesamiento de Exportaciones

## Contexto

En el Trabajo Práctico Integrador II de Libre Closet se implementaron tres microservicios (`calendar-svc`, `wear-stats-svc` y `weather-svc`) más `event-bridge`, pero no existía un servicio de exportaciones asíncronas (`export-svc`) ni un esquema de procesamiento paralelo tolerante a fallas para trabajos largos.

El Primer Final (Variante D) requiere incorporar y escalar el procesamiento de exportaciones bajo el patrón *Competing Consumers* con las siguientes garantías:

1. **Idempotencia de creación (R1):** `POST /v2/exports` con cabecera `Idempotency-Key` debe devolver el mismo `job_id` ante el mismo cuerpo dentro de 24 h y responder `422` si la misma clave llega con un cuerpo distinto.
2. **Escalado horizontal sin duplicados (R2):** con `docker compose up --scale export-worker=3`, múltiples réplicas compiten por la cola procesando un trabajo a la vez por réplica, con toma atómica y estado compartido.
3. **Tolerancia a caídas (R3):** si una réplica de `export-worker` muere abruptamente (`SIGKILL`) a mitad de un trabajo en estado `running`, otra réplica debe retomarlo y completarlo en 30 s como máximo; ningún trabajo puede quedar en `running` indefinidamente.
4. **Cancelación controlada (R4):** `DELETE /v2/exports/{id}` debe pasar a `cancelled` de inmediato si está `queued`, ser detectada en ≤ 2 s por el worker si está `running` (deteniendo el procesamiento sin generar archivo final) y responder `409` si ya está `done`.
5. **Observabilidad (R5):** métricas Prometheus `export_queue_depth` y el histograma `export_job_duration_seconds`, además de logs JSON con `worker_id` y `job_id` en cada transición de estado.

## Decisión

### 1. Dónde vive el estado compartido y qué cambia respecto del TP II

Siguiendo la política *Database per Service* establecida en el **ADR-009**, se introduce una base de datos propia **PostgreSQL 16 (`export-db`)** exclusiva para `export-svc` y `export-worker`, separada tanto del PostgreSQL del monolito como de `calendar-db`. Además, se agrega un volumen compartido **`exportfiles`** montado en `/data/exports` (lectura/escritura en `export-worker`, solo lectura en `export-svc` para descargas).

Respecto del almacenamiento del TP II:
- En el TP II no existía almacén para trabajos de exportación (solo `calendar-db`, `stats-db` y `weather-cache`).
- En lugar de mantener una cola en memoria o archivos locales dentro de un único contenedor worker —modelo que impide escalar con `--scale export-worker=3` y pierde trabajos en curso ante un reinicio—, **todo el estado de coordinación vive de forma transaccional en `export-db`** mediante tres tablas:
  - `export_jobs`: estado del trabajo (`queued | running | done | cancelled | failed`), parámetros normalizados, `worker_id`, `attempt_count`, `lease_expires_at`, `cancel_requested`, `file_path`, `row_count`, `duration_seconds` y marcas temporales.
  - `idempotency_keys`: clave `idempotency_key` (PK), `request_hash` (SHA-256 del JSON canónico), `job_id` (FK a `export_jobs`) y `expires_at` (`created_at + 24 h`).
  - `export_job_executions`: registro auditable de cada toma de trabajo (`job_id`, `worker_id`, `attempt`, `started_at`, `finished_at`, `outcome`), permitiendo comprobar qué worker tomó cada trabajo y que no existan ejecuciones duplicadas.

### 2. Cómo se evita que dos workers tomen el mismo trabajo

Cada réplica de `export-worker` se identifica con un `worker_id` único derivado del hostname del contenedor (o variable `WORKER_ID`) y ejecuta un **bucle estrictamente secuencial de un trabajo a la vez**.

La toma de trabajo se realiza de forma atómica en una sola transacción SQL usando **`FOR UPDATE SKIP LOCKED`**:

```sql
WITH candidate AS (
    SELECT id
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
FROM candidate
WHERE j.id = candidate.id
RETURNING j.*;
```

`FOR UPDATE SKIP LOCKED` garantiza a nivel de motor de base de datos que dos workers concurrentes nunca bloquean ni toman la misma fila.

### 3. Recuperación ante caída de un worker (Lease + Heartbeat + Fencing)

- Al tomar un trabajo, el worker obtiene un **lease de 8 segundos** (`WORKER_LEASE_SECONDS=8`, configurable por entorno).
- Mientras procesa el trabajo página a página contra el monolito (o stub), una tarea auxiliar del worker renueva el lease cada **2 segundos** (`WORKER_HEARTBEAT_SECONDS=2`) verificando además el token de *fencing* (`WHERE id = $id AND status = 'running' AND worker_id = $worker_id AND attempt_count = $attempt`).
- Si el worker muere por `SIGKILL`, deja de renovar el lease; a los ~8 s `lease_expires_at < NOW()` habilita a cualquier réplica viva a reclamar el trabajo (tiempo total de recuperación muy por debajo del límite de 30 s).
- Si un trabajo venció su lease pero ya tenía `cancel_requested = TRUE`, el barrido atómico de expirados lo finaliza directamente en `cancelled` para que ningún trabajo quede atrapado en `running`.
- Si un worker lento intentara escribir tras perder su lease, la verificación de *fencing* (`worker_id` y `attempt_count`) falla en la transacción final y descarta su archivo temporal sin sobrescribir el resultado del nuevo propietario.

### 4. Cancelación cooperativa y consistencia de archivos

- `DELETE /v2/exports/{id}`:
  - Si el estado es `queued`, actualiza atómicamente a `cancelled` y responde `200 OK`.
  - Si el estado es `running`, marca `cancel_requested = TRUE` y responde `202 Accepted`.
  - Si el estado es `done` (o `failed`), responde `409 Conflict`.
- Cada worker consulta `cancel_requested` cada **0.3 segundos** (`WORKER_CANCEL_POLL_SECONDS=0.3`). Al detectar cancelación, cancela de inmediato la corrutina de descarga/serialización, borra su archivo temporal (`/data/exports/{job_id}.{attempt}.tmp`) y confirma `status = 'cancelled'` en DB en menos de 1 s (cota requerida: ≤ 2 s).
- Para eliminar cualquier condición de carrera entre finalización y cancelación, el paso `running -> done` toma `SELECT ... FOR UPDATE` sobre `export_jobs`, verifica `cancel_requested = FALSE`, renombra atómicamente `{job_id}.{attempt}.tmp` a `{job_id}.{ext}` y confirma `status = 'done'` dentro de la misma transacción. Así, un trabajo `cancelled` nunca deja archivo final en disco.

## Alternativas descartadas

| Alternativa | Por qué se descartó |
| --- | --- |
| **Cola de trabajo solo en RabbitMQ (`prefetch=1`) sin estado/lease en DB** | RabbitMQ distribuye mensajes, pero por sí solo no resuelve consulta de estado por `job_id`, ventana de idempotencia de 24 h con conflicto `422`, registro auditable de ejecuciones ni cancelación cooperativa en < 2 s sincronizada atómicamente con el archivo final. Habría que mantener igualmente una DB y lidiar con doble fuente de verdad (*dual write*) entre broker y base. |
| **Redis (`BLPOP` / Streams `XREADGROUP` + `XAUTOCLAIM`)** | Aunque tiene baja latencia, requiere mantener múltiples scripts Lua para garantizar atomicidad entre idempotencia, cancelación, fencing y auditoría de intentos, con garantías ACID menos directas ante cortes abruptos que PostgreSQL. Además, PostgreSQL 16 ya se utiliza en `calendar-db` del mismo proyecto. |
| **Locks en disco (`flock`) o SQLite en volumen compartido** | SQLite y bloqueos POSIX sobre volúmenes compartidos no toleran bien concurrencia de escritura desde varios contenedores y dejan bloqueos huérfanos o corrupción ante `docker kill`. |

## Consecuencias

### Positivas
- **Fuente única de verdad ACID:** idempotencia, cola, ownership, leases, cancelación e historial de ejecuciones son transaccionales en `export-db`.
- **Escalado trivial con Compose:** `docker compose up --scale export-worker=3` funciona sin puertos fijos ni nombres de contenedor estáticos; las réplicas se balancean automáticamente.
- **Sin duplicados ni archivos corruptos:** `SKIP LOCKED` + *fencing* + escritura temporal con `os.replace` bajo lock transaccional garantizan consistencia exacta.
- **Observabilidad directa:** `export_queue_depth` y el histograma `export_job_duration_seconds` se exponen tanto desde `export-svc` como desde cada réplica de `export-worker`.

### Negativas
- **Carga de polling en PostgreSQL:** cada réplica ociosa consulta la tabla cada ~250 ms y cada réplica activa hace heartbeat/chequeo de cancelación periódico. Para escalar a cientos de workers sería necesario migrar a `LISTEN/NOTIFY` o combinar con un broker dedicado.
- **Latencia de recuperación acoplada al TTL del lease:** ante una muerte abrupta (`SIGKILL`), el trabajo espera hasta `WORKER_LEASE_SECONDS` (8 s) antes de ser retomado, y el reprocesamiento vuelve a empezar desde la página 1 (sin *checkpoint* intermedio).
- **Acoplamiento del volumen compartido `exportfiles` a un solo host:** en VM-2 y en CI funciona mediante un volumen Docker compartido; en un clúster multi-nodo requeriría reemplazar el volumen local por almacenamiento de objetos (MinIO/S3).
- **Mayor consumo de memoria en VM-2:** se suma un contenedor `postgres:16-alpine` (`export-db`) y las réplicas adicionales de `export-worker`.

