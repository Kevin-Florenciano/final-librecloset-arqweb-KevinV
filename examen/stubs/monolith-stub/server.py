"""Stub del monolito Libre Closet para CI (respeta /auth/login, /outfits, /calendar, /garments)."""
import json
import os
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.getenv("PORT", "9000"))
PAGE_DELAY_MS = int(os.getenv("STUB_PAGE_DELAY_MS", "80"))
TOTAL_ITEMS = int(os.getenv("STUB_TOTAL_ITEMS", "15000"))


def _build_items(resource: str, page: int, limit: int, owner_id: int | None) -> tuple[list[dict], bool]:
    start = (page - 1) * limit
    if start >= TOTAL_ITEMS:
        return [], False
    end = min(start + limit, TOTAL_ITEMS)
    base_dt = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    items = []
    for idx in range(start, end):
        item_id = idx + 1
        uid = owner_id if owner_id is not None else ((idx % 5) + 1)
        dt = (base_dt + timedelta(hours=idx)).isoformat()
        if resource == "calendar":
            items.append({
                "id": item_id,
                "date": dt,
                "outfit_id": (idx % 100) + 1,
                "outfit_name": f"Outfit {(idx % 100) + 1}",
                "owner_id": uid,
                "worn": (idx % 2 == 0),
                "worn_at": dt if idx % 2 == 0 else None,
            })
        elif resource == "garments":
            items.append({
                "id": item_id,
                "name": f"Prenda {item_id}",
                "category": ["top", "bottom", "shoes", "outerwear"][idx % 4],
                "color": ["negro", "blanco", "azul", "beige"][idx % 4],
                "owner_id": uid,
                "updated_at": dt,
            })
        else:
            items.append({
                "id": item_id,
                "name": f"Outfit {item_id}",
                "season": ["verano", "invierno", "entretiempo"][idx % 3],
                "owner_id": uid,
                "updated_at": dt,
            })
    return items, end < TOTAL_ITEMS


class MonolithStubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):  # noqa: A002
        return

    def _send_json(self, code: int, payload: dict, extra_headers: dict[str, str] | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8", errors="ignore") if length > 0 else ""
        if parsed.path == "/auth/login":
            form = parse_qs(raw)
            email = (form.get("email") or [""])[0]
            password = (form.get("password") or [""])[0]
            if not email or not password:
                self._send_json(401, {"error": "invalid_credentials"})
                return
            self._send_json(
                302,
                {"status": "authenticated", "email": email},
                extra_headers={
                    "Set-Cookie": "access_token=stub-librecloset-session; Path=/; HttpOnly",
                    "Location": "/",
                },
            )
            return
        self._send_json(404, {"error": "not_found"})

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            self._send_json(200, {"status": "ok"})
            return

        if parsed.path in ("/outfits", "/calendar", "/garments"):
            if PAGE_DELAY_MS > 0:
                time.sleep(PAGE_DELAY_MS / 1000.0)
            qs = parse_qs(parsed.query)
            page = max(1, int((qs.get("page") or ["1"])[0]))
            limit = min(200, max(1, int((qs.get("limit") or ["25"])[0])))
            owner_raw = (qs.get("owner_id") or [None])[0]
            owner_id = int(owner_raw) if owner_raw and owner_raw.isdigit() else None
            resource = parsed.path.lstrip("/")
            items, has_more = _build_items(resource, page, limit, owner_id)
            self._send_json(200, {"page": page, "limit": limit, "has_more": has_more, "items": items})
            return

        self._send_json(404, {"error": "not_found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), MonolithStubHandler)
    print(f"monolith-stub escuchando en :{PORT} (delay={PAGE_DELAY_MS}ms)", flush=True)
    server.serve_forever()

