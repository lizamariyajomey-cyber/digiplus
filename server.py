import json
import os
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


class NocHandler(SimpleHTTPRequestHandler):
    def _send_json(self, payload, status=200):
        # Mandatory output contract addendum: top-level handover_ref
        wrapped = {"handover_ref": "NOC-8884"}
        wrapped.update(payload)
        body = json.dumps(wrapped).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/api/summary", "/api/incidents", "/api/sleeping", "/api/heatmap"):
            if not os.path.exists("output.json"):
                self._send_json({"error": "Run pipeline.py first"}, status=404)
                return
            with open("output.json", "r") as f:
                data = json.load(f)

            if parsed.path == "/api/summary":
                self._send_json(data)
            elif parsed.path == "/api/incidents":
                self._send_json({"incidents": data.get("incidents", [])})
            elif parsed.path == "/api/sleeping":
                self._send_json({"sleeping_suspects": data.get("sleeping_suspects", [])})
            elif parsed.path == "/api/heatmap":
                self._send_json({"heatmap": data.get("heatmap", {})})
            return

        if parsed.path == "/":
            self.path = "/index.html"
        return super().do_GET()


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 8000), NocHandler)
    print("NOC Console running at http://127.0.0.1:8000 (Ctrl+C to stop)")
    server.serve_forever()