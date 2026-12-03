# Registro de Uso de Asistentes de IA

## Herramienta utilizada

- **Antigravity (Google DeepMind)** integrado en el entorno de desarrollo local.

## Para qué se utilizó

### Exploración y scaffolding inicial:

- Generación de plantillas sintácticas para el esqueleto de especificaciones OpenAPI 3.1 y la sintaxis base de diagramas Mermaid.
- Generación de código repetitivo (boilerplate) en Python/FastAPI (modelos Pydantic base y esqueletos de endpoints).

### Sintaxis de automatización:

- Asistencia puntual en la estructura de bloques sintácticos para el workflow de GitHub Actions (`.github/workflows/examen.yml`) y formato base de reportes JUnit.

## Cómo se verificó lo generado

- **Auditoría de código:** revisión manual de cada estructura generada para descartar alucinaciones de sintaxis o contratos inconsistentes con los servicios existentes del TP II.
- **Validación estricta en pipeline:** ejecución de la suite de pruebas unitarias y de contrato (`make examen-test`) con aislamiento de red (`--network none`) y pruebas de integración end-to-end (`make examen-e2e`) con escalado dinámico de workers y derribo intencional de procesos.
- **Validación empírica en laboratorio:** ejecución directa de los scripts de verificación (`verificar.sh`) y del experimento E1 en las VMs, corroborando la consistencia de las métricas en Prometheus y los registros JSON.
