"""Serves the console and a small JSON API from out/results.json. Standard library only."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HANDOVER_REF = "NOC-5879"
ROUTES = {"/api/summary": "summary", "/api/incidents": "incidents",
          "/api/sleeping": "sleeping", "/api/map": "map",
          "/api/timeseries": "timeseries"}


def envelope(**body):
    """Every JSON document the API returns goes through here."""
    return {"handover_ref": HANDOVER_REF, **body}


class Handler(BaseHTTPRequestHandler):
    results = {}

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            with open("index.html", "rb") as f:
                self.reply(200, "text/html; charset=utf-8", f.read())
        elif path in ROUTES:
            self.send_json(200, envelope(data=self.results[ROUTES[path]]))
        else:
            self.send_json(404, envelope(error="not found"))

    def send_error(self, code, message=None, explain=None):
        """Errors raised by the standard library are JSON too."""
        self.send_json(code, envelope(error=message or "request failed"))

    def send_json(self, code, document):
        self.reply(code, "application/json", json.dumps(document).encode())

    def reply(self, code, content_type, body):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--results", default="out/results.json")
    args = parser.parse_args()
    with open(args.results) as f:
        Handler.results = json.load(f)
    print(f"Console: http://localhost:{args.port}")
    ThreadingHTTPServer(("127.0.0.1", args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
