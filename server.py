import argparse
import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from ledger import Ledger, Rejected


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data, content_type='application/json'):
        payload = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(payload)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path == '/':
            self.reply(200, Path(__file__).with_name('index.html').read_bytes(), 'text/html; charset=utf-8')
        elif self.path == '/api/state':
            self.reply(200, self.server.ledger.snapshot())
        else:
            self.reply(404, {'error': 'Unknown route'})

    def do_POST(self):
        if self.path != '/api/transfers':
            return self.reply(404, {'error': 'Unknown route'})
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 4096 or self.headers.get_content_type() != 'application/json':
                raise Rejected(400, 'Expected JSON up to 4096 bytes')
            body = json.loads(self.rfile.read(size).decode())
            row, created = self.server.ledger.post(self.headers.get('Idempotency-Key'), body)
            self.reply(201 if created else 200, row)
        except (ValueError, RecursionError):
            self.reply(400, {'error': 'Invalid JSON or length'})
        except Rejected as exc:
            self.reply(exc.status, {'error': str(exc)})
        except sqlite3.Error:
            self.reply(503, {'error': 'Database unavailable. Retry with the same key.'})


def create_server(path, port=8080):
    ledger = Ledger(path)
    server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    server.ledger = ledger
    return server


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--db', default='demo.sqlite')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    with create_server(args.db, args.port) as http:
        print(f'Open http://127.0.0.1:{http.server_port}', flush=True)
        http.serve_forever()
