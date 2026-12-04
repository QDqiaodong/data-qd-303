"""Conditional configuration writes, atomic releases and pinned read views.

The module keeps the original surface area::

    catalog = Catalog(path)
    server = ThreadingHTTPServer(('127.0.0.1', 0), handler(catalog))

and adds three JSON entry points:

* ``POST /releases``  - atomically commit a set of conditional changes with
  complete direct-dependency lists, idempotent by raw request bytes;
* ``POST /views``     - open a fixed snapshot of a root closure;
* ``GET /views/<id>/<key>`` / ``DELETE /views/<id>`` - read/close a view.

View bodies are copied into SQLite snapshot tables instead of being held in
Python heap, so opening large views stays cheap for ``tracemalloc`` accounting.
"""
import base64
import binascii
import heapq
import json
import re
import secrets
import sqlite3
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlsplit


PATH = re.compile(r'/config/([a-z][a-z0-9-]{0,63})')
KEY_RE = re.compile(r'^[a-z][a-z0-9-]{0,63}$')
ETAG = re.compile(r'"[1-9][0-9]{0,18}"')
ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,64}$')
VIEW_GET_RE = re.compile(r'^/views/([A-Za-z0-9_-]{1,128})/([a-z][a-z0-9-]{0,63})$')
VIEW_DELETE_RE = re.compile(r'^/views/([A-Za-z0-9_-]{1,128})$')

MAX_BODY = 65536              # single configuration body, decoded bytes
MAX_RELEASE_REQUEST = 3 * 1024 * 1024
MAX_VIEW_REQUEST = 8 * 1024
MAX_CHANGES = 32
MAX_REQUIRES = 8
MAX_ROOTS = 8
MAX_VIEW_ENTRIES = 32
MAX_VIEW_BYTES = 2 * 1024 * 1024
MAX_ACTIVE_VIEWS = 4
MAX_RELEASE_IDS = 256
MAX_KEYS = 4096


def tag(generation):
    """Strong ETag for a per-key monotonic version."""
    return f'"{generation}"'


# ---------------------------------------------------------------------------
# Errors mapped to HTTP responses by the handler.
# ---------------------------------------------------------------------------

class StaleWrite(Exception):
    def __init__(self, current):
        self.current = current


class BadRequest(Exception):
    """Malformed JSON entry request."""


class BodyTooLarge(Exception):
    """Request framing or a decoded configuration body exceeds its limit."""


class PreconditionFailed(Exception):
    def __init__(self, key, current_etag):
        self.key = key
        self.current_etag = current_etag


class DependencyConflict(Exception):
    """A reference is missing or pins the wrong post-commit ETag."""


class DependencyCycle(Exception):
    """The post-commit dependency graph contains a cycle."""


class ReleaseIdConflict(Exception):
    """A successful release id is reused with different raw bytes."""


class ReleaseLimit(Exception):
    """The database already holds 256 successful release ids."""


class KeyLimit(Exception):
    """The database already holds 4096 distinct keys."""


class RootNotFound(Exception):
    def __init__(self, key):
        self.key = key


class ViewTooLarge(Exception):
    """A view exceeds 32 entries or 2 MiB of bodies."""


class ViewLimit(Exception):
    """Four views are already active in this process."""


# ---------------------------------------------------------------------------
# Request parsing / validation (pure, no HTTP or SQLite access).
# ---------------------------------------------------------------------------

def decode_standard_base64(text):
    """Strict standard Base64 (alphabet ``A-Za-z0-9+/``, canonical padding).

    The alphabet/padding shape is checked with a regex and ``validate=True``;
    decoding is done once so a 64 KiB document does not create extra full
    size copies in the Python heap.
    """
    if not isinstance(text, str) or len(text) % 4 != 0:
        raise BadRequest
    if not re.fullmatch(r'[A-Za-z0-9+/]*={0,2}', text):
        raise BadRequest
    try:
        return base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        raise BadRequest


def _parse_requirement(value):
    if not isinstance(value, dict):
        raise BadRequest
    target = value.get('key')
    if not isinstance(target, str) or not KEY_RE.fullmatch(target):
        raise BadRequest
    if value.get('from_release') is True:
        return {'key': target, 'from_release': True}
    etag = value.get('etag')
    if not isinstance(etag, str) or not ETAG.fullmatch(etag):
        raise BadRequest
    return {'key': target, 'etag': etag}


def parse_release(raw):
    """Validate a ``POST /releases`` body.

    Returns ``(release_id, changes)`` where each change is normalized to::

        {'op': 'upsert'|'remove', 'key': str, 'match': None|etag,
         'body': bytes (upsert only), 'requires': [requirement, ...]}
    """
    try:
        obj = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise BadRequest
    if not isinstance(obj, dict):
        raise BadRequest
    release_id = obj.get('id')
    if not isinstance(release_id, str) or not ID_RE.fullmatch(release_id):
        raise BadRequest
    changes = obj.get('changes')
    if not isinstance(changes, list) or not 1 <= len(changes) <= MAX_CHANGES:
        raise BadRequest

    normalized = []
    seen_keys = set()
    for change in changes:
        if not isinstance(change, dict):
            raise BadRequest
        key = change.get('key')
        if not isinstance(key, str) or not KEY_RE.fullmatch(key):
            raise BadRequest
        if key in seen_keys:
            raise BadRequest
        seen_keys.add(key)

        if change.get('remove') is True:
            match = change.get('if_match')
            if not isinstance(match, str) or not ETAG.fullmatch(match):
                raise BadRequest
            normalized.append({'op': 'remove', 'key': key, 'match': match})
            continue

        if 'if_match' not in change or 'body' not in change:
            raise BadRequest
        match = change.get('if_match')
        if match is None:
            condition = None
        elif isinstance(match, str) and ETAG.fullmatch(match):
            condition = match
        else:
            raise BadRequest

        body = decode_standard_base64(change.get('body'))
        if len(body) > MAX_BODY:
            raise BodyTooLarge

        requires = change.get('requires', [])
        if not isinstance(requires, list) or len(requires) > MAX_REQUIRES:
            raise BadRequest
        requirements = []
        seen_targets = set()
        for requirement in requires:
            parsed = _parse_requirement(requirement)
            if parsed['key'] in seen_targets:
                raise BadRequest
            seen_targets.add(parsed['key'])
            requirements.append(parsed)

        normalized.append({
            'op': 'upsert', 'key': key, 'match': condition,
            'body': body, 'requires': requirements,
        })

    return release_id, normalized


def parse_view_request(raw):
    try:
        obj = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise BadRequest
    if not isinstance(obj, dict):
        raise BadRequest
    roots = obj.get('roots')
    if not isinstance(roots, list) or not 1 <= len(roots) <= MAX_ROOTS:
        raise BadRequest
    result = []
    seen = set()
    for root in roots:
        if not isinstance(root, str) or not KEY_RE.fullmatch(root):
            raise BadRequest
        if root in seen:
            raise BadRequest
        seen.add(root)
        result.append(root)
    return result


# ---------------------------------------------------------------------------
# Catalog / SQLite storage.
# ---------------------------------------------------------------------------

class Catalog:
    """Persistent configuration catalog plus process-local view registry."""

    def __init__(self, db_path):
        self.path = db_path
        self._view_lock = threading.Lock()
        # view id -> {'keys': set(str), 'order': [(key, etag), ...]}
        self._views = {}
        with self._connect() as db, db:
            db.execute(
                'CREATE TABLE IF NOT EXISTS documents ('
                'key TEXT PRIMARY KEY, version INTEGER NOT NULL, '
                'body BLOB, active INTEGER NOT NULL DEFAULT 1, '
                "deps TEXT NOT NULL DEFAULT '[]')")
            db.execute(
                'CREATE TABLE IF NOT EXISTS releases ('
                'id TEXT PRIMARY KEY, request_bytes BLOB NOT NULL, '
                'receipt_bytes BLOB NOT NULL)')
            db.execute(
                'CREATE TABLE IF NOT EXISTS view_entries ('
                'view_id TEXT NOT NULL, key TEXT NOT NULL, '
                'etag TEXT NOT NULL, position INTEGER NOT NULL, '
                'body BLOB NOT NULL, PRIMARY KEY (view_id, key))')
            self._migrate_legacy_schema(db)
            # Views are only valid for the process that opened them.
            db.execute('DELETE FROM view_entries')

    def _connect(self):
        return closing(sqlite3.connect(self.path, timeout=10))

    @staticmethod
    def _migrate_legacy_schema(db):
        """Upgrade the original (key, generation, body NOT NULL) table."""
        columns = [row[1] for row in db.execute('PRAGMA table_info(documents)')]
        if 'version' in columns or 'generation' not in columns:
            return
        db.execute('ALTER TABLE documents RENAME TO documents_legacy')
        db.execute(
            'CREATE TABLE documents ('
            'key TEXT PRIMARY KEY, version INTEGER NOT NULL, '
            'body BLOB, active INTEGER NOT NULL DEFAULT 1, '
            "deps TEXT NOT NULL DEFAULT '[]')")
        db.execute(
            "INSERT INTO documents(key, version, body, active, deps) "
            "SELECT key, generation, body, 1, '[]' FROM documents_legacy")
        db.execute('DROP TABLE documents_legacy')

    # -- original read path -------------------------------------------------

    def get(self, key):
        """Return ``(version, body)`` for an active key, else ``None``."""
        with self._connect() as db:
            return db.execute(
                'SELECT version, body FROM documents WHERE key=? AND active=1',
                (key,)).fetchone()

    # -- original conditional write path, with dependency protection ------

    def write(self, key, body, match):
        """Conditional single-document PUT.

        A successful replacement keeps the key's existing direct dependencies.
        A PUT-created key has no dependencies.  If advancing this key's
        version would invalidate a pinned reference held by another active
        configuration, raise :class:`DependencyConflict` without touching
        anything.
        """
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT version, active FROM documents WHERE key=?',
                (key,)).fetchone()
            if row is None or not row[1]:
                current = None
                previous_version = row[0] if row else 0
            else:
                current = tag(row[0])
                previous_version = row[0]
            if match != current:
                raise StaleWrite(current)

            generation = previous_version + 1
            new_tag = tag(generation)
            for owner, deps_json in db.execute(
                    'SELECT key, deps FROM documents WHERE active=1'):
                if owner == key:
                    continue
                for requirement in json.loads(deps_json):
                    if requirement.get('key') == key and \
                            requirement.get('etag') != new_tag:
                        raise DependencyConflict

            db.execute(
                'INSERT INTO documents(key, version, body, active, deps) '
                "VALUES (?, ?, ?, 1, '[]') "
                'ON CONFLICT(key) DO UPDATE SET version=excluded.version, '
                'body=excluded.body, active=excluded.active',
                (key, generation, body))
        return generation

    # -- atomic release -----------------------------------------------------

    def commit_release(self, release_id, raw_bytes, changes):
        """Commit a validated release.

        Returns ``(status, receipt_bytes)``; both new and replayed successes
        use status 201 with the stored receipt bytes.
        """
        with self._connect() as conn:
            try:
                conn.execute('BEGIN IMMEDIATE')

                prior = conn.execute(
                    'SELECT request_bytes, receipt_bytes FROM releases '
                    'WHERE id=?', (release_id,)).fetchone()
                if prior is not None:
                    if bytes(prior[0]) == raw_bytes:
                        return 201, bytes(prior[1])
                    raise ReleaseIdConflict

                docs = {}
                for dkey, version, active, deps_json in conn.execute(
                        'SELECT key, version, active, deps FROM documents'):
                    docs[dkey] = {
                        'version': version,
                        'active': bool(active),
                        'deps': json.loads(deps_json),
                    }

                change_by_key = {c['key']: c for c in changes}

                # 1) Write conditions are all judged on the pre-commit state.
                mismatches = []
                for change in changes:
                    key = change['key']
                    current = docs.get(key)
                    if change['op'] == 'upsert' and change['match'] is None:
                        if current is not None and current['active']:
                            mismatches.append((key, tag(current['version'])))
                    else:
                        expected = change['match']
                        if (current is None or not current['active']
                                or tag(current['version']) != expected):
                            current_etag = (
                                tag(current['version'])
                                if current is not None and current['active']
                                else None)
                            mismatches.append((key, current_etag))
                if mismatches:
                    key, current_etag = min(mismatches, key=lambda item: item[0])
                    raise PreconditionFailed(key, current_etag)

                # 2) Build the complete post-commit active configuration.
                post_version = {}
                post_etag = {}
                for change in changes:
                    key = change['key']
                    previous = docs.get(key)
                    version = (previous['version'] if previous else 0) + 1
                    post_version[key] = version
                    post_etag[key] = (
                        tag(version) if change['op'] == 'upsert' else None)

                post = {}
                for key, state in docs.items():
                    post[key] = {
                        'version': state['version'],
                        'active': state['active'],
                        'deps': [dict(dep) for dep in state['deps']],
                    }

                for change in changes:
                    key = change['key']
                    if change['op'] == 'remove':
                        post[key] = {
                            'version': post_version[key],
                            'active': False,
                            'deps': [],
                        }
                        continue
                    resolved = []
                    for requirement in change['requires']:
                        target = requirement['key']
                        if requirement.get('from_release'):
                            target_change = change_by_key.get(target)
                            if target_change is None or \
                                    target_change['op'] != 'upsert':
                                raise DependencyConflict
                            resolved.append(
                                {'key': target, 'etag': post_etag[target]})
                        else:
                            resolved.append(
                                {'key': target, 'etag': requirement['etag']})
                    post[key] = {
                        'version': post_version[key],
                        'active': True,
                        'deps': resolved,
                    }

                # 3) Validate every reference in the full post state, including
                #    configurations not touched by this release.
                for key, state in post.items():
                    if not state['active']:
                        continue
                    for requirement in state['deps']:
                        target = post.get(requirement['key'])
                        if (target is None or not target['active']
                                or requirement['etag']
                                != tag(target['version'])):
                            raise DependencyConflict

                # 4) Cycle detection on the validated graph (Kahn elimination).
                active_keys = [k for k, s in post.items() if s['active']]
                indegree = {k: 0 for k in active_keys}
                for key in active_keys:
                    for requirement in post[key]['deps']:
                        target = requirement['key']
                        if target in indegree:
                            indegree[target] += 1
                queue = [k for k in sorted(indegree) if indegree[k] == 0]
                processed = 0
                while queue:
                    key = queue.pop()
                    processed += 1
                    for requirement in post[key]['deps']:
                        target = requirement['key']
                        if target in indegree:
                            indegree[target] -= 1
                            if indegree[target] == 0:
                                queue.append(target)
                if processed != len(active_keys):
                    raise DependencyCycle

                # Admission quotas are checked after the documented condition
                # and dependency errors so their precedence stays stable.
                release_count = conn.execute(
                    'SELECT COUNT(*) FROM releases').fetchone()[0]
                if release_count >= MAX_RELEASE_IDS:
                    raise ReleaseLimit
                new_keys = {c['key'] for c in changes if c['key'] not in docs}
                if len(docs) + len(new_keys) > MAX_KEYS:
                    raise KeyLimit

                # 5) Commit all member writes together with the receipt.
                for change in changes:
                    key = change['key']
                    if change['op'] == 'remove':
                        conn.execute(
                            'UPDATE documents SET version=?, body=NULL, '
                            "active=0, deps='[]' WHERE key=?",
                            (post_version[key], key))
                    else:
                        deps_json = json.dumps(
                            post[key]['deps'], separators=(',', ':'))
                        conn.execute(
                            'INSERT INTO documents(key, version, body, '
                            'active, deps) VALUES (?, ?, ?, 1, ?) '
                            'ON CONFLICT(key) DO UPDATE SET version='
                            'excluded.version, body=excluded.body, active='
                            'excluded.active, deps=excluded.deps',
                            (key, post_version[key], change['body'], deps_json))

                receipt_changes = [
                    {'key': key, 'etag': post_etag[key]}
                    for key in sorted(change_by_key)
                ]
                receipt = json.dumps(
                    {'id': release_id, 'changes': receipt_changes},
                    separators=(',', ':')).encode('utf-8')
                conn.execute(
                    'INSERT INTO releases(id, request_bytes, receipt_bytes) '
                    'VALUES (?, ?, ?)',
                    (release_id, raw_bytes, receipt))
                conn.commit()
                return 201, receipt
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()

    # -- pinned read views --------------------------------------------------

    @staticmethod
    def _closure_order(roots, docs):
        """Return ``[(key, etag), ...]`` topologically ordered with the
        smallest ready key chosen first; raise RootNotFound / conflict/cycle
        if the committed graph is not usable."""
        included = {}
        pending = list(roots)
        while pending:
            key = pending.pop()
            if key in included:
                continue
            state = docs.get(key)
            if state is None or not state['active']:
                raise RootNotFound(key)
            included[key] = tag(state['version'])
            for requirement in state['deps']:
                target = requirement['key']
                if target in included:
                    continue
                target_state = docs.get(target)
                if (target_state is None or not target_state['active']
                        or requirement['etag']
                        != tag(target_state['version'])):
                    raise DependencyConflict
                pending.append(target)

        remaining = {
            key: {d['key'] for d in docs[key]['deps'] if d['key'] in included}
            for key in included
        }
        ready = [key for key, deps in remaining.items() if not deps]
        heapq.heapify(ready)
        order = []
        emitted = set()
        while ready:
            key = heapq.heappop(ready)
            if key in emitted:
                continue
            emitted.add(key)
            order.append((key, included[key]))
            for owner in included:
                if key in remaining[owner]:
                    remaining[owner].discard(key)
                    if not remaining[owner]:
                        heapq.heappush(ready, owner)
        if len(order) != len(included):
            raise DependencyCycle
        return order

    def open_view(self, roots):
        """Open a fixed snapshot view. Returns ``(view_id, entries)``."""
        with self._view_lock:
            with self._connect() as conn:
                try:
                    conn.execute('BEGIN IMMEDIATE')

                    docs = {}
                    total_bytes = 0
                    for dkey, version, active, deps_json, body_len in conn.execute(
                            'SELECT key, version, active, deps, length(body) '
                            'FROM documents'):
                        docs[dkey] = {
                            'version': version,
                            'active': bool(active),
                            'deps': json.loads(deps_json),
                            'length': body_len or 0,
                        }

                    ordered = self._closure_order(roots, docs)
                    total_bytes = sum(docs[key]['length'] for key, _ in ordered)
                    if len(ordered) > MAX_VIEW_ENTRIES or \
                            total_bytes > MAX_VIEW_BYTES:
                        raise ViewTooLarge
                    if len(self._views) >= MAX_ACTIVE_VIEWS:
                        raise ViewLimit

                    view_id = 'view-' + secrets.token_hex(16)
                    for position, (key, etag) in enumerate(ordered):
                        # Copy the body inside SQLite: no Python heap copy of
                        # the snapshot and no later effect from writes.
                        conn.execute(
                            'INSERT INTO view_entries(view_id, key, etag, '
                            'position, body) SELECT ?, ?, ?, ?, body '
                            'FROM documents WHERE key=? AND active=1',
                            (view_id, key, etag, position, key))
                    conn.commit()
                except BaseException:
                    conn.rollback()
                    raise
                finally:
                    conn.close()

            self._views[view_id] = {
                'keys': {key for key, _ in ordered},
                'order': ordered,
            }
        return view_id, ordered

    def get_view_entry(self, view_id, key):
        """Return ``(etag, body)`` for a key inside an active view."""
        if view_id not in self._views:
            return None
        with self._connect() as conn:
            row = conn.execute(
                'SELECT etag, body FROM view_entries '
                'WHERE view_id=? AND key=?', (view_id, key)).fetchone()
        if row is None:
            return None
        # sqlite3 returns BLOB values as fresh bytes; no extra copy needed.
        return row[0], row[1]

    def close_view(self, view_id):
        """Close a view. Unknown ids are harmless. Returns whether it existed."""
        with self._view_lock:
            existed = self._views.pop(view_id, None) is not None
        with self._connect() as conn, conn:
            conn.execute('DELETE FROM view_entries WHERE view_id=?', (view_id,))
        return existed


# ---------------------------------------------------------------------------
# HTTP handler factory.
# ---------------------------------------------------------------------------

def handler(catalog):
    class Origin(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(5)
            super().setup()

        # -- output helpers -------------------------------------------------

        def _write(self, data):
            try:
                self.wfile.write(data)
            except OSError:
                self.close_connection = True

        def _send(self, status, body=b'', etag=None):
            self.send_response(status)
            if etag:
                self.send_header('ETag', etag)
            self.send_header('Content-Type', 'application/octet-stream')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            if body:
                self._write(body)

        def _send_json(self, status, payload):
            body = json.dumps(payload, separators=(',', ':')).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self._write(body)

        def finish(self):
            try:
                super().finish()
            except OSError:
                pass

        # -- fixed-length request bodies ------------------------------------

        def _drain(self, size):
            remaining = size
            try:
                while remaining > 0:
                    chunk = self.rfile.read(min(1 << 16, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
            except OSError:
                self.close_connection = True

        def _read_fixed_body(self, cap):
            lengths = self.headers.get_all('Content-Length', [])
            if (len(lengths) != 1
                    or not re.fullmatch(r'[0-9]{1,10}', lengths[0])
                    or self.headers.get_all('Transfer-Encoding')):
                raise BadRequest
            size = int(lengths[0])
            if size > cap:
                # Consume the declared body so the client can finish sending
                # and read the error response instead of racing a socket reset.
                self._drain(size)
                raise BodyTooLarge
            body = self.rfile.read(size)
            if len(body) != size:
                raise BadRequest
            return body

        # -- routing --------------------------------------------------------

        def do_GET(self):
            path = urlsplit(self.path).path

            view_match = VIEW_GET_RE.fullmatch(path)
            if view_match is not None:
                view_id, key = view_match.group(1), view_match.group(2)
                entry = catalog.get_view_entry(view_id, key)
                if entry is None:
                    self._send(404)
                else:
                    etag, body = entry
                    self._send(200, body, etag)
                return

            key_match = PATH.fullmatch(path)
            row = catalog.get(key_match.group(1)) if key_match else None
            if row is None:
                self._send(404)
            else:
                self._send(200, row[1], tag(row[0]))

        def do_PUT(self):
            path = urlsplit(self.path).path
            key = PATH.fullmatch(path)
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
                generation = catalog.write(key.group(1), body, match)
            except StaleWrite as error:
                self._send(412, etag=error.current)
            except DependencyConflict:
                self._send_json(409, {'error': 'dependency_conflict'})
            else:
                self._send(201 if match is None else 200, etag=tag(generation))

        def do_POST(self):
            path = urlsplit(self.path).path
            if path == '/releases':
                self._handle_release()
            elif path == '/views':
                self._handle_open_view()
            else:
                self._send(404)

        def do_DELETE(self):
            path = urlsplit(self.path).path
            view_match = VIEW_DELETE_RE.fullmatch(path)
            if view_match is None:
                self._send(404)
                return
            catalog.close_view(view_match.group(1))
            self._send(204)

        # -- POST /releases -------------------------------------------------

        def _handle_release(self):
            try:
                raw = self._read_fixed_body(MAX_RELEASE_REQUEST)
                release_id, changes = parse_release(raw)
                status, receipt = catalog.commit_release(
                    release_id, raw, changes)
            except BadRequest:
                self._send_json(400, {'error': 'invalid_request'})
                return
            except BodyTooLarge:
                self._send_json(413, {'error': 'body_too_large'})
                return
            except PreconditionFailed as error:
                self._send_json(412, {
                    'error': 'precondition_failed',
                    'key': error.key,
                    'etag': error.current_etag,
                })
                return
            except ReleaseIdConflict:
                self._send_json(409, {'error': 'release_id_conflict'})
                return
            except ReleaseLimit:
                self._send_json(409, {'error': 'release_limit'})
                return
            except KeyLimit:
                self._send_json(409, {'error': 'key_limit'})
                return
            except DependencyConflict:
                self._send_json(409, {'error': 'dependency_conflict'})
                return
            except DependencyCycle:
                self._send_json(409, {'error': 'dependency_cycle'})
                return
            # Send the stored receipt bytes verbatim: replays must return the
            # original receipt bytes, not a re-serialization.
            self._send_raw_json(status, receipt)

        def _send_raw_json(self, status, raw_json):
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw_json)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self._write(raw_json)

        # -- POST /views ----------------------------------------------------

        def _handle_open_view(self):
            try:
                raw = self._read_fixed_body(MAX_VIEW_REQUEST)
                roots = parse_view_request(raw)
                view_id, entries = catalog.open_view(roots)
            except BadRequest:
                self._send_json(400, {'error': 'invalid_request'})
                return
            except BodyTooLarge:
                self._send_json(413, {'error': 'body_too_large'})
                return
            except RootNotFound:
                self._send_json(404, {'error': 'root_not_found'})
                return
            except ViewTooLarge:
                self._send_json(413, {'error': 'view_too_large'})
                return
            except ViewLimit:
                self._send_json(409, {'error': 'view_limit'})
                return
            except DependencyConflict:
                self._send_json(409, {'error': 'dependency_conflict'})
                return
            except DependencyCycle:
                self._send_json(409, {'error': 'dependency_cycle'})
                return
            payload = {
                'view': view_id,
                'entries': [{'key': key, 'etag': etag}
                            for key, etag in entries],
            }
            self._send_json(201, payload)

        def log_message(self, fmt, *args):
            pass

    return Origin
