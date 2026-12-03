"""Share mutable configuration documents through HTTP conditional updates."""
import re
import sqlite3
from contextlib import closing
from http.server import BaseHTTPRequestHandler


PATH = re.compile(r'/config/([a-z][a-z0-9-]{0,63})')
ETAG = re.compile(r'"[1-9][0-9]{0,18}"')
MAX_BODY = 65536


def tag(generation):
    return f'"{generation}"'


class StaleWrite(Exception):
    def __init__(self, current):
        self.current = current


class Catalog:
    def __init__(self, db_path):
        self.path = db_path
        with self._connect() as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS documents (key TEXT PRIMARY KEY, generation INTEGER NOT NULL, '
                       'body BLOB NOT NULL)')

    def _connect(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    def get(self, key):
        with self._connect() as db:
            return db.execute('SELECT generation,body FROM documents WHERE key=?', (key,)).fetchone()

    def write(self, key, body, match):
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            existing = db.execute('SELECT generation FROM documents WHERE key=?', (key,)).fetchone()
            current = tag(existing[0]) if existing else None
            if match != current:
                raise StaleWrite(current)
            generation = existing[0] + 1 if existing else 1
            db.execute('INSERT INTO documents VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET '
                       'generation=excluded.generation, body=excluded.body', (key, generation, body))
        return generation


def handler(catalog):
    class Origin(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(3)
            super().setup()

        def _send(self, status, body=b'', etag=None):
            self.send_response(status)
            if etag:
                self.send_header('ETag', etag)
            self.send_header('Content-Type', 'application/octet-stream')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self):
            key = PATH.fullmatch(self.path)
            row = catalog.get(key[1]) if key else None
            if row is None:
                self._send(404)
            else:
                self._send(200, row[1], tag(row[0]))

        def do_PUT(self):
            key = PATH.fullmatch(self.path)
            if key is None:
                self._send(404)
                return
            matches = self.headers.get_all('If-Match', [])
            creates = self.headers.get_all('If-None-Match', [])
            if not matches and not creates:
                self._send(428)
                return
            if len(matches) == 1 and not creates and ETAG.fullmatch(matches[0]):
                match = matches[0]
            elif not matches and creates == ['*']:
                match = None
            else:
                self._send(400)
                return
            lengths = self.headers.get_all('Content-Length', [])
            if (len(lengths) != 1 or not re.fullmatch(r'[0-9]{1,10}', lengths[0])
                    or self.headers.get_all('Transfer-Encoding')):
                self._send(400)
                return
            size = int(lengths[0])
            if size > MAX_BODY:
                self._send(413)
                return
            body = self.rfile.read(size)
            if len(body) != size:
                self._send(400)
                return
            try:
                generation = catalog.write(key[1], body, match)
            except StaleWrite as error:
                self._send(412, etag=error.current)
            else:
                self._send(201 if match is None else 200, etag=tag(generation))

        def log_message(self, fmt, *args):
            pass

    return Origin
