"""Configuración por variables de entorno (Twelve-Factor, factor III)."""
import socket
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "export-svc"

    # Base de datos propia (database per service, ADR-009 / ADR-011)
    database_url: str = "postgresql://exports:exports@export-db:5432/exports"

    # Directorio compartido entre export-svc y las réplicas de export-worker
    export_dir: str = "/data/exports"

    # Identidad y tiempos del worker competitivo
    worker_id: str = ""
    worker_lease_seconds: float = 8.0
    worker_heartbeat_seconds: float = 2.0
    worker_poll_seconds: float = 0.25
    worker_cancel_poll_seconds: float = 0.3
    worker_metrics_port: int = 8001

    # Idempotencia (R1)
    idempotency_ttl_hours: int = 24

    # Origen de datos: monolito Libre Closet (o stub en CI) y fallback opcional a calendar-svc
    monolith_url: str = ""
    monolith_verify_tls: bool = False
    svc_email: str = ""
    svc_password: str = ""
    monolith_timeout_seconds: float = 5.0
    calendar_svc_url: str = ""

    def resolved_worker_id(self) -> str:
        if self.worker_id:
            return self.worker_id
        return f"worker-{socket.gethostname()}"


settings = Settings()

