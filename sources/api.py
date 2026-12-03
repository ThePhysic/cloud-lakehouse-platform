"""Local simulated authenticated operational events API with a generation-bound cursor."""

import argparse
import hashlib
import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit


def handler(path, token):
    class Events(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            if url.path != "/v1/events":
                return self.send_error(404)
            if token and not hmac.compare_digest(
                self.headers.get("Authorization", ""), f"Bearer {token}"
            ):
                return self.send_error(401)
            params = parse_qs(url.query)
            # A cursor carries a digest of its consumed prefix. Appending preserves old cursors.
            # Rewriting that prefix requires a new source generation and an explicit backfill.
            data = Path(path).read_bytes()
            if data and not data.endswith(b"\n"):
                return self.send_error(503)
            lines = data.splitlines(keepends=True)
            try:
                start = int(params.get("cursor", [0])[0])
                limit = int(params.get("limit", [100])[0])
                if not 0 <= start <= len(lines) or not 1 <= limit <= 1000:
                    raise ValueError
            except ValueError:
                return self.send_error(400)
            prefix = hashlib.sha256(b"".join(lines[:start]))
            if start and params.get("generation", [""])[0] != prefix.hexdigest():
                return self.send_error(409)
            end = min(len(lines), start + limit)
            selected = lines[start:end]
            prefix.update(b"".join(selected))
            payload = json.dumps(
                {
                    "generation": params.get("generation", [""])[0],
                    "next_generation": prefix.hexdigest(),
                    "items": [json.loads(x) for x in selected],
                    "next": end,
                    "has_more": end < len(lines),
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    return Events


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--port", type=int, default=18085)
    args = parser.parse_args()
    ThreadingHTTPServer(
        ("127.0.0.1", args.port), handler(args.events, os.environ["P7_API_TOKEN"])
    ).serve_forever()
