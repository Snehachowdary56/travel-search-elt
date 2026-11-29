"""Small local HTTP servers that stand in for third-party APIs.

* HotelAPI: paginated hotel inventory (GET /hotels?page=N&page_size=M). Fails the first request of a run
  with HTTP 503 so the client's retry logic is exercised.
* CRMAPI: the marketing tool that reverse ETL syncs audiences into (POST /contacts/batch, DELETE /contacts/batch).
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class _Server:
    def __init__(self, handler_cls):
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
        self.httpd.app = self  # type: ignore[attr-defined]
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()


class _Quiet(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, code: int, body: dict):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(n) or b"{}")


class HotelAPI(_Server):
    def __init__(self, hotels: list[dict], fail_first: bool = True):
        self.hotels, self.fail_first, self.requests = hotels, fail_first, 0
        super().__init__(_HotelHandler)


class _HotelHandler(_Quiet):
    def do_GET(self):
        app: HotelAPI = self.server.app  # type: ignore[attr-defined]
        app.requests += 1
        if app.fail_first and app.requests == 1:
            return self._send(503, {"error": "temporarily unavailable"})
        q = parse_qs(urlparse(self.path).query)
        try:
            page, size = int(q.get("page", ["1"])[0]), int(q.get("page_size", ["100"])[0])
        except ValueError:
            return self._send(400, {"error": "page must be a number"})
        items = app.hotels[(page - 1) * size: page * size]
        nxt = page + 1 if page * size < len(app.hotels) else None
        self._send(200, {"data": items, "next_page": nxt})


class CRMAPI(_Server):
    def __init__(self):
        self.contacts: dict[str, dict] = {}
        self.calls: list[tuple[str, int]] = []
        super().__init__(_CRMHandler)


class _CRMHandler(_Quiet):
    def do_POST(self):
        app: CRMAPI = self.server.app  # type: ignore[attr-defined]
        rows = self._body()["contacts"]
        for r in rows:
            app.contacts[r["external_id"]] = r
        app.calls.append(("upsert", len(rows)))
        self._send(200, {"upserted": len(rows)})

    def do_DELETE(self):
        app: CRMAPI = self.server.app  # type: ignore[attr-defined]
        ids = self._body()["external_ids"]
        for i in ids:
            app.contacts.pop(i, None)
        app.calls.append(("delete", len(ids)))
        self._send(200, {"deleted": len(ids)})
