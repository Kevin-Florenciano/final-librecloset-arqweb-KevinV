#!/usr/bin/env bash
# Orquestador del Experimento E1 en VM-1 (Parte 4).
# Corre la ráfaga de 60 exportaciones con 1 worker, luego con 3 workers,
# y finalmente con 3 workers matando uno a mitad de la ráfaga.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

DC2=(docker --context cna-node1 compose -p vm2 -f cna/deploy/vm2/docker-compose.yml --env-file cna/deploy/vm2/.env)

echo "==> 1/3 Escalando a 1 export-worker y ejecutando ráfaga de 60 exportaciones..."
"${DC2[@]}" up -d --scale export-worker=1 export-worker
sleep 6
python3 examen/scripts/experimento-e1.py --modo 1-worker --cantidad 60 --max-pages 15

echo
echo "==> 2/3 Escalando a 3 export-workers y ejecutando ráfaga de 60 exportaciones..."
"${DC2[@]}" up -d --scale export-worker=3 export-worker
sleep 8
python3 examen/scripts/experimento-e1.py --modo 3-workers --cantidad 60 --max-pages 15

echo
echo "==> 3/3 Escenario de falla: 3 export-workers matando 1 a mitad de la ráfaga..."
"${DC2[@]}" up -d --scale export-worker=3 export-worker
sleep 8
python3 examen/scripts/experimento-e1.py --modo falla --cantidad 60 --max-pages 15

echo
echo "==> Restaurando 3 export-workers..."
"${DC2[@]}" up -d --scale export-worker=3 export-worker
echo "Listo. Resultados JSON guardados en examen/evidencias/EX-D-E1-*.json"

