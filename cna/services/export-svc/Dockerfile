# Etapa 1: instalar dependencias
FROM python:3.12-slim AS build
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# Etapa 2: imagen de producción mínima y sin root
FROM python:3.12-slim AS runtime
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app \
    && mkdir -p /data/exports \
    && chown 10001:10001 /data/exports
COPY --from=build /install /usr/local
WORKDIR /app
COPY app ./app
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

# Etapa 3: imagen de pruebas unitarias y de contrato (sin red al ejecutar pytest)
FROM runtime AS test
USER 0
RUN pip install --no-cache-dir pytest==8.3.5 pyyaml==6.0.2
COPY tests ./tests
USER 10001
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"]

