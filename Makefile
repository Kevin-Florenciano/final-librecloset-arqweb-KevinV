# Makefile del Primer Final (Variante D – export-svc / export-worker)
# Objetivos requeridos por CI y evaluación:
#   make examen-test   pruebas unitarias y de contrato sin red externa (JUnit XML)
#   make examen-e2e    levanta stack con --scale export-worker=3, corre T1-T4 + R5 y genera resultados/
.PHONY: examen-test examen-e2e clean-resultados

RESULTADOS_DIR ?= $(CURDIR)/resultados
COMPOSE_E2E := docker compose -p examen-e2e -f $(CURDIR)/examen/docker-compose.e2e.yml

examen-test:
	@mkdir -p "$(RESULTADOS_DIR)"
	docker build --target test -t export-svc:test "$(CURDIR)/cna/services/export-svc"
	docker run --rm --network none \
		--user "$$(id -u):$$(id -g)" \
		-e HOME=/tmp \
		-e OPENAPI_SPEC_PATH=/contracts/export-svc.openapi.yaml \
		-v "$(RESULTADOS_DIR)":/resultados \
		-v "$(CURDIR)/examen/contratos":/contracts:ro \
		export-svc:test \
		python -m pytest -v -p no:cacheprovider --junitxml=/resultados/junit-unit.xml

examen-e2e:
	@mkdir -p "$(RESULTADOS_DIR)"
	@set -e; \
	cleanup() { \
		rc=$$?; \
		if [ $$rc -ne 0 ]; then \
			echo "=== Logs del stack examen-e2e tras fallo ===" >&2; \
			$(COMPOSE_E2E) logs --tail=80 >&2 || true; \
		fi; \
		$(COMPOSE_E2E) down -v --remove-orphans >/dev/null 2>&1 || true; \
		exit $$rc; \
	}; \
	trap cleanup EXIT; \
	$(COMPOSE_E2E) down -v --remove-orphans >/dev/null 2>&1 || true; \
	$(COMPOSE_E2E) up -d --build --scale export-worker=3 --wait; \
	RESULTADOS_DIR="$(RESULTADOS_DIR)" bash "$(CURDIR)/examen/verificar.sh"

clean-resultados:
	rm -rf "$(RESULTADOS_DIR)"

