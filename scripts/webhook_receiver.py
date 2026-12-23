from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        print(f'WEBHOOK {self.path} {body.decode()}', flush=True)
        self.send_response(500 if self.path.startswith('/fail') else 200)
        self.end_headers()


ThreadingHTTPServer(('0.0.0.0', 9000), Handler).serve_forever()
