# Registro de Uso de Asistentes de IA

## Herramienta utilizada

- **Antigravity (Google DeepMind)** integrado en el entorno de desarrollo local.

## Para qué se utilizó

1. **Análisis comparativo inicial**: inspección de la estructura real del repositorio del TP II (`calendar-svc`, `wear-stats-svc`, `weather-svc`, `event-bridge`) para evaluar el esfuerzo y riesgos entre la Variante A y la Variante D.
2. **Diseño de la Variante D**: redacción asistida del borrador de ADR-011, contrato OpenAPI 3.1 (`export-svc.openapi.yaml`) y diagrama de secuencia en Mermaid con caminos de error (`cancelacion-exportacion.mmd`).
3. **Implementación**: desarrollo de `export-svc` y `export-worker` en Python/FastAPI + PostgreSQL (`FOR UPDATE SKIP LOCKED`, `pg_advisory_xact_lock`, lease/heartbeat con fencing y cancelación cooperativa), stub del monolito para CI, configuración de Docker Compose, Nginx gateway y Prometheus.
4. **Automatización de pruebas y experimento**: creación de la suite unitaria y de contrato (`make examen-test`), pruebas E2E T1–T4 + R5 (`make examen-e2e`, `examen/verificar.sh`), workflow `.github/workflows/examen.yml` y script de medición para el experimento E1 en la VM.

## Cómo se verificó lo generado

- Revisión manual línea por línea de la lógica transaccional SQL (`FOR UPDATE SKIP LOCKED`, fencing de `worker_id`/`attempt_count`, manejo de `Idempotency-Key` y confirmación atómica `tmp -> rename`).
- Verificación sintáctica y pruebas unitarias locales en Python.
- Ejecución completa en GitHub Actions (`.github/workflows/examen.yml`) de `make examen-test` (en contenedor con `--network none`) y `make examen-e2e` (stack real con `--scale export-worker=3`, `docker kill` real en T3 y cancelación en vivo en T4), inspeccionando los reportes JUnit y `resultados/verificacion.json`.
- Ejecución y captura real del Experimento E1 (60 exportaciones con 1 worker, 3 workers y escenario de falla) en las VMs de Libre Closet.

