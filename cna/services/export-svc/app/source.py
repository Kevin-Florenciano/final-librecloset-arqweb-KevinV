"""Cliente de lectura paginada contra el monolito Libre Closet (o stub en CI)."""
import logging
import re
from typing import Any

import httpx

from .tracing import SpanKind, inject, tracer

log = logging.getLogger("export-source")

OUTFIT_LINK_RE = re.compile(r'/outfits/(\d+)')


class DataSourceClient:
    """Obtiene páginas de outfits, calendario o prendas respetando la API real de Libre Closet."""

    def __init__(
        self,
        *,
        monolith_url: str,
        email: str = "",
        password: str = "",
        timeout: float = 5.0,
        verify_tls: bool = False,
        calendar_svc_url: str = "",
    ):
        self.monolith_url = monolith_url.rstrip("/")
        self.calendar_svc_url = calendar_svc_url.rstrip("/")
        self.email = email
        self.password = password
        self.logged_in = False
        self.client = httpx.AsyncClient(timeout=timeout, verify=verify_tls, follow_redirects=False)

    async def close(self) -> None:
        await self.client.aclose()

    async def _ensure_login(self) -> None:
        if self.logged_in or not (self.monolith_url and self.email and self.password):
            return
        resp = await self.client.post(
            f"{self.monolith_url}/auth/login",
            data={"email": self.email, "password": self.password},
        )
        if resp.status_code not in (200, 302, 303):
            raise RuntimeError(f"login contra el monolito falló (HTTP {resp.status_code})")
        self.logged_in = True

    def _endpoint_for(self, resource: str) -> str:
        if resource == "calendar":
            return "/calendar"
        if resource == "wardrobe":
            return "/garments"
        return "/outfits"

    async def fetch_page(
        self,
        *,
        resource: str,
        page: int,
        page_size: int,
        owner_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Retorna (filas_de_la_pagina, hay_mas_paginas)."""
        # Si es calendario y hay calendar-svc disponible sin monolito configurado, usarlo directo
        if not self.monolith_url and self.calendar_svc_url:
            return await self._fetch_from_calendar_svc(page, page_size, owner_id, date_from, date_to)

        if not self.monolith_url:
            # Modo autónomo sin URL externa configurada
            rows = [
                {
                    "id": (page - 1) * page_size + idx + 1,
                    "resource": resource,
                    "name": f"{resource}-item-{(page - 1) * page_size + idx + 1}",
                    "owner_id": owner_id or 1,
                }
                for idx in range(page_size)
            ]
            return rows, True

        await self._ensure_login()
        path = self._endpoint_for(resource)
        params: dict[str, Any] = {"page": page, "limit": page_size}
        if owner_id is not None:
            params["owner_id"] = owner_id
        if date_from:
            params["from"] = date_from
        if date_to:
            params["to"] = date_to

        headers = inject({"Accept": "application/json"})
        with tracer.start_as_current_span(
            f"GET {path}",
            kind=SpanKind.CLIENT,
            attributes={"export.resource": resource, "export.page": page},
        ) as span:
            resp = await self.client.get(f"{self.monolith_url}{path}", params=params, headers=headers)
            if resp.status_code in (301, 302, 401) and self.email and self.password:
                self.logged_in = False
                await self._ensure_login()
                resp = await self.client.get(f"{self.monolith_url}{path}", params=params, headers=headers)
            span.set_attribute("http.response.status_code", resp.status_code)

        if resp.status_code >= 400:
            raise RuntimeError(f"origen de datos respondió HTTP {resp.status_code} en {path}")

        content_type = resp.headers.get("content-type", "")
        if "application/json" in content_type:
            data = resp.json()
            if isinstance(data, list):
                return data, len(data) >= page_size
            items = data.get("items") or data.get("entries") or data.get("data") or []
            has_more = bool(data.get("has_more", len(items) >= page_size))
            return list(items), has_more

        # El monolito Libre Closet 0.6.0 sirve HTML en /outfits y /calendar:
        # combinamos los enlaces encontrados (o calendar-svc) para generar filas reales del dominio.
        if resource == "calendar" and self.calendar_svc_url:
            return await self._fetch_from_calendar_svc(page, page_size, owner_id, date_from, date_to)

        ids = sorted({int(m) for m in OUTFIT_LINK_RE.findall(resp.text)})
        if ids:
            rows = [
                {
                    "id": oid,
                    "resource": resource,
                    "name": f"outfit-{oid}",
                    "owner_id": owner_id or 1,
                    "url": f"{self.monolith_url}/outfits/{oid}",
                    "page": page,
                }
                for oid in ids[:page_size]
            ]
            return rows, True

        # Página HTML válida sin enlaces parseables (por ejemplo catálogo vacío o filtro sin resultados)
        rows = [
            {
                "id": page,
                "resource": resource,
                "name": f"librecloset-{resource}-page-{page}",
                "owner_id": owner_id or 1,
                "status_code": resp.status_code,
            }
        ]
        return rows, True

    async def _fetch_from_calendar_svc(
        self,
        page: int,
        page_size: int,
        owner_id: int | None,
        date_from: str | None,
        date_to: str | None,
    ) -> tuple[list[dict[str, Any]], bool]:
        params: dict[str, Any] = {}
        if owner_id is not None:
            params["owner_id"] = owner_id
        if date_from:
            params["from"] = date_from
        if date_to:
            params["to"] = date_to
        resp = await self.client.get(f"{self.calendar_svc_url}/v2/calendar", params=params, headers=inject({}))
        if resp.status_code >= 400:
            raise RuntimeError(f"calendar-svc respondió HTTP {resp.status_code}")
        entries = resp.json().get("entries", [])
        start = (page - 1) * page_size
        slice_rows = entries[start : start + page_size]
        has_more = (start + page_size) < len(entries)
        return slice_rows, has_more

