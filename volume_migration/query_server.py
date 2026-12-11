"""Small stdlib HTTP mount-query endpoint used by reference benchmarks."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import unquote, urlparse

from volume_migration.catalog import MountCatalog
from volume_migration.errors import MountNotFound
from volume_migration.model import MountMapping


def mapping_to_json(mapping: MountMapping) -> dict:
    return {
        "volume_id": mapping.volume_id,
        "domain_id": mapping.domain_id,
        "container_id": mapping.container_id,
        "plane": mapping.plane.value,
        "store_root": mapping.store_root,
        "relative_path": mapping.relative_path,
        "source_path": mapping.source_path,
        "mount_target": mapping.mount_target,
        "generation": mapping.generation,
        "fence_epoch": mapping.fence_epoch,
        "digest": mapping.digest,
        "file_count": mapping.file_count,
        "size_bytes": mapping.size_bytes,
    }


class MountQueryHandler(BaseHTTPRequestHandler):
    server: "MountQueryHTTPServer"

    def do_GET(self) -> None:  # noqa: N802 - stdlib handler naming
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            self._send_json(200, {"status": "ok"})
            return
        if parsed.path.startswith("/mounts/"):
            volume_id = unquote(parsed.path[len("/mounts/") :])
            try:
                mapping = self.server.catalog.query(volume_id)
            except MountNotFound:
                self._send_json(404, {"error": "mount_not_found", "volume_id": volume_id})
                return
            self._send_json(200, mapping_to_json(mapping))
            return
        self._send_json(404, {"error": "not_found"})

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        return


class MountQueryHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], catalog: MountCatalog):
        super().__init__(address, MountQueryHandler)
        self.catalog = catalog


def start_query_server(
    catalog: MountCatalog,
    host: str = "127.0.0.1",
    port: int = 0,
) -> MountQueryHTTPServer:
    server = MountQueryHTTPServer((host, port), catalog)
    thread = Thread(target=server.serve_forever, name="mount-query-http", daemon=True)
    thread.start()
    return server


def server_url(server: MountQueryHTTPServer) -> str:
    host, port = server.server_address
    return f"http://{host}:{port}"
