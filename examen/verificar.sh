#!/usr/bin/env bash
# Ejecuta las pruebas E2E T1-T4 y verificación de R5 contra el stack levantado,
# escribiendo resultados/verificacion.json y resultados/junit-e2e.xml.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p "${RESULTADOS_DIR:-resultados}"
python3 examen/tests/e2e_suite.py

