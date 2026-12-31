"""HTTP server entrypoint for GET /api/v1/dispatch/manifest.

Uses FastAPI + Uvicorn when installed (inside offline Docker image), and falls back seamlessly
to Python's multi-threaded stdlib ThreadingHTTPServer in bare offline sandboxes.
"""

from __future__ import annotations

import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from dispatch_api.app import query_manifest_payload


class _StdlibDispatchHandler(BaseHTTPRequestHandler):
    db_url: str | None = None

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            body = json.dumps({"status": "ok"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/v1/dispatch/manifest":
            qs = parse_qs(parsed.query)
            hub_id = qs.get("hub_id", [None])[0]
            wave_id = qs.get("wave_id", [None])[0]
            try:
                payload = query_manifest_payload(hub_id=hub_id, wave_id=wave_id, db_url=self.db_url)
                body = json.dumps(payload, sort_keys=True).encode("utf-8")
                self.send_response(200)
            except Exception as exc:
                body = json.dumps({"error": str(exc)}).encode("utf-8")
                self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()


def start_background_http_server(
    db_url: str,
    *,
    host: str = "127.0.0.1",
    port: int = 0,
) -> tuple[ThreadingHTTPServer, str]:
    """Start a real multi-threaded HTTP server on an ephemeral port for E03 concurrency testing."""

    class BoundHandler(_StdlibDispatchHandler):
        pass

    BoundHandler.db_url = db_url
    httpd = ThreadingHTTPServer((host, port), BoundHandler)
    actual_port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    endpoint = f"{host}:{actual_port}"
    return httpd, endpoint


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Dispatch Manifest HTTP Server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--stdlib-only", action="store_true")
    args = parser.parse_args()

    if not args.stdlib_only:
        try:
            import uvicorn
            from dispatch_api.app import create_fastapi_app

            uvicorn.run(create_fastapi_app(), host=args.host, port=args.port, log_level="warning")
            return 0
        except ImportError:
            pass

    httpd = ThreadingHTTPServer((args.host, args.port), _StdlibDispatchHandler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
