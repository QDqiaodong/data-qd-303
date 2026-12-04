"""Online migration of a live configuration catalog to another local disk.

The original :class:`~conditional_origin.Catalog`, :func:`handler` and
``demo.serve`` surface is unchanged.  This module adds an operations entry
point that serves the same loopback HTTP API while a SQLite catalog is moved
from one local file system to another::

    with MovingOrigin(source, control_dir) as origin:
        origin.prepare(target)
        new_path = origin.promote()

Design summary
--------------

* The active catalog is a :class:`MovingCatalog` (a thin :class:`Catalog`
  subclass).  Business writes are serialized by a process-local reentrant
  lock; each HTTP request still opens its own SQLite connection.
* The source database is switched to WAL so a long-lived read transaction
  (the migration snapshot) never blocks writers.  Automatic checkpoints are
  disabled on every connection we open, which keeps the main database file
  frozen between controlled checkpoints and makes a coherent ordinary-file
  baseline copy possible without pausing writes.
* ``prepare`` checkpoints the source, copies the main database file with
  plain file I/O (so the work is visible in ``/proc/self/io``), then opens a
  fixed snapshot and incrementally reconciles the ``documents`` and
  ``releases`` tables into the target through SQLite.  Target failures never
  touch the source and never block business writes.
* ``promote`` refreshes the snapshot while holding the write lock (a clear
  hand-off point), reconciles only the small remaining difference, verifies
  parity and flips the active path.  Requests waiting on the lock then run
  exactly once, against the target.
* Already opened views keep a dedicated SQLite connection to the file that
  backed them, so they stay readable even after the source directory is
  taken offline.
"""
import json
import os
import sqlite3
import threading
from contextlib import closing
from http.server import ThreadingHTTPServer
from pathlib import Path

from conditional_origin import Catalog, handler


# Remaining difference larger than this many bytes makes promote() decline
# quickly with not_ready; the operator should run prepare() once more.
PROMOTE_DIFF_BUDGET = 256 * 1024

# Rows per target transaction while reconciling.
RECONCILE_CHUNK = 128

# How long a target operation waits on another connection's write lock before
# the target is declared unavailable.  Kept far below the 2 s acceptance
# budget.
TARGET_LOCK_TIMEOUT = 0.5

_STATE_FILE = 'move-state.json'
_COPY_SUFFIX = '.moving-copy'


class MoveError(Exception):
    """An operational migration failure.

    ``reason`` is one of the documented machine-readable strings, currently
    ``not_ready``, ``target_unavailable``, ``already_promoted`` or
    ``io_error``.
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


def _read_io_counters():
    counters = {}
    with open('/proc/self/io', 'r', encoding='ascii') as proc:
        for line in proc:
            name, value = line.split()
            counters[name.rstrip(':')] = int(value)
    return counters['rchar'], counters['wchar']


class MovingCatalog(Catalog):
    """Catalog with a swappable active file and migration-aware views."""

    def __init__(self, db_path):
        self._move_lock = threading.RLock()
        self._active_path = os.path.abspath(os.fspath(db_path))
        # view id -> absolute path of the database that backs the view
        self._view_backing = {}
        # backing path -> (sqlite connection, per-connection lock)
        self._view_connections = {}
        super().__init__(self._active_path)

    # -- connection management ---------------------------------------------

    def _connect(self):
        conn = sqlite3.connect(
            self._active_path, timeout=10, check_same_thread=False)
        # Automatic checkpoints are driven by the migration code; business
        # connections must never rewrite the main file mid-copy.
        try:
            conn.execute('PRAGMA wal_autocheckpoint=0')
        except sqlite3.DatabaseError:
            conn.close()
            raise
        return closing(conn)

    def active_path(self):
        with self._move_lock:
            return self._active_path

    def flip_to(self, new_path):
        with self._move_lock:
            self._active_path = os.path.abspath(os.fspath(new_path))
            self.path = self._active_path

    # -- business writes go through the migration lock ---------------------

    def write(self, key, body, match):
        with self._move_lock:
            return super().write(key, body, match)

    def commit_release(self, release_id, raw_bytes, changes):
        with self._move_lock:
            return super().commit_release(release_id, raw_bytes, changes)

    def open_view(self, roots):
        with self._move_lock:
            view_id, entries = super().open_view(roots)
            backing = self._active_path
        with self._view_lock:
            self._view_backing[view_id] = backing
            # Eagerly pin a connection to the backing file so the view stays
            # readable even if that file's directory is taken offline later.
            if backing not in self._view_connections:
                self._view_connections[backing] = \
                    self._make_view_connection(backing)
        return view_id, entries

    def _make_view_connection(self, backing_path):
        conn = sqlite3.connect(
            backing_path, timeout=10, check_same_thread=False)
        conn.execute('PRAGMA wal_autocheckpoint=0')
        return conn, threading.Lock()

    # -- views stay pinned to their original backing file ------------------

    def _view_connection(self, backing_path):
        with self._view_lock:
            cached = self._view_connections.get(backing_path)
            if cached is None:
                cached = self._make_view_connection(backing_path)
                self._view_connections[backing_path] = cached
            return cached

    def get_view_entry(self, view_id, key):
        with self._view_lock:
            backing = self._view_backing.get(view_id)
        if backing is None:
            return None
        conn, conn_lock = self._view_connection(backing)
        with conn_lock:
            row = conn.execute(
                'SELECT etag, body FROM view_entries '
                'WHERE view_id=? AND key=?', (view_id, key)).fetchone()
        if row is None:
            return None
        return row[0], row[1]

    def close_view(self, view_id):
        with self._view_lock:
            existed = self._views.pop(view_id, None) is not None
            backing = self._view_backing.pop(view_id, None)
        if backing is None:
            return existed
        try:
            conn, conn_lock = self._view_connection(backing)
            with conn_lock:
                conn.execute(
                    'DELETE FROM view_entries WHERE view_id=?', (view_id,))
                conn.commit()
        except sqlite3.DatabaseError:
            # The backing file may already be gone; the in-memory view is
            # closed regardless, which is the externally visible contract.
            pass
        return existed

    def shutdown_connections(self):
        with self._view_lock:
            cached = list(self._view_connections.values())
            self._view_connections.clear()
        for conn, _lock in cached:
            try:
                conn.close()
            except sqlite3.DatabaseError:
                pass


class _MigrationHTTPServer(ThreadingHTTPServer):
    # The stdlib default listen backlog is small; a burst of concurrent
    # clients (for example writes landing during the hand-off) can otherwise
    # hit TCP-level connection resets unrelated to the migration logic.
    request_queue_size = 256
    daemon_threads = True
    allow_reuse_address = True


class MovingOrigin:
    """Loopback HTTP configuration origin with one online migration."""

    def __init__(self, source, control_dir):
        self._source = self._require_existing_file(source, 'source')
        self._control_dir = Path(control_dir)
        try:
            self._control_dir.mkdir(parents=False, exist_ok=True)
        except (FileNotFoundError, NotADirectoryError) as error:
            raise ValueError(f'invalid control_dir: {control_dir!r}') from error
        if not self._control_dir.is_dir():
            raise ValueError(f'invalid control_dir: {control_dir!r}')
        self._state_path = self._control_dir / _STATE_FILE

        self._command_lock = threading.RLock()
        self._state = self._load_state()
        self._target = self._state.get('target')
        self._promoted = self._state.get('stage') == 'promoted'

        self._snapshot_conn = None
        self._catalog = None
        self._httpd = None
        self._serve_thread = None
        self._port = None
        # When reopening after a successful promotion the source path may be
        # gone; only the target has to be reachable.
        self._source_available = Path(self._source).is_file()

    # -- properties / context management -----------------------------------

    @property
    def port(self):
        if self._port is None:
            raise MoveError('io_error', 'service is not running')
        return self._port

    def __enter__(self):
        with self._command_lock:
            if self._promoted:
                active = self._target
                if not Path(active).is_file():
                    raise MoveError(
                        'target_unavailable',
                        f'promoted target is missing: {active}')
            else:
                active = self._source
                if Path(active).exists() and not Path(active).is_file():
                    raise ValueError(
                        f'source is not a regular file: {active}')
                if not Path(active).parent.is_dir():
                    raise MoveError(
                        'io_error',
                        f'source parent directory is missing: '
                        f'{Path(active).parent}')
                self._source_available = Path(active).is_file()
                self._enable_wal(active)

            self._catalog = MovingCatalog(active)
            self._httpd = _MigrationHTTPServer(
                ('127.0.0.1', 0), handler(self._catalog))
            self._port = self._httpd.server_port
            self._serve_thread = threading.Thread(
                target=self._httpd.serve_forever,
                kwargs={'poll_interval': 0.02},
                name='moving-origin-http',
                daemon=True,
            )
            self._serve_thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        with self._command_lock:
            httpd, thread = self._httpd, self._serve_thread
            self._httpd = self._serve_thread = None
        if httpd is not None:
            httpd.shutdown()
            if thread is not None:
                thread.join()
            httpd.server_close()
        with self._command_lock:
            self._close_snapshot()
            if self._catalog is not None:
                self._catalog.shutdown_connections()
                self._catalog = None
            self._port = None
        return False

    # -- public operations --------------------------------------------------

    def prepare(self, target, *, on_copy_started=None):
        with self._command_lock:
            if self._catalog is None:
                raise MoveError('io_error', 'service is not running')
            if self._promoted:
                raise MoveError(
                    'already_promoted', 'this migration has been promoted')
            target_path = self._validate_target(target)

            # The source may have been taken offline after a promotion; a new
            # preparation is impossible in that state.
            if not Path(self._source).is_file():
                raise MoveError(
                    'io_error', f'source database is missing: {self._source}')

            if self._target is None:
                self._target = target_path
                self._persist_state('prepared')
            need_baseline = not Path(target_path).is_file()
            if need_baseline:
                if not self._target_is_healthy(target_path, allow_missing=True):
                    # Our own target from an earlier attempt is unreadable:
                    # remove it and rebuild from scratch.  Foreign files are
                    # rejected earlier and never reach this branch.
                    self._remove_own_target(target_path)
                self._baseline_copy(target_path)
                self._initialize_target(target_path)
                if on_copy_started is not None:
                    # Baseline bytes have reached the target, but the
                    # incremental catch-up has not run yet: the preparation
                    # is visibly incomplete while the service keeps serving.
                    on_copy_started()
            elif not self._target_is_healthy(target_path):
                self._remove_own_target(target_path)
                self._baseline_copy(target_path)
                self._initialize_target(target_path)

            self._refresh_snapshot()
            self._reconcile(target_path)
            self._persist_state('prepared')
            return None

    def promote(self):
        with self._command_lock:
            if self._catalog is None:
                raise MoveError('io_error', 'service is not running')
            if self._promoted:
                return self._target
            if not self._target or not Path(self._target).is_file():
                raise MoveError('not_ready', 'no prepared target exists')

            # Refresh the snapshot under the write lock so it contains every
            # source write committed before the hand-off.  The same lock is
            # held across the flip and the state-file commit, making this one
            # unambiguous hand-off point: requests wait here, then execute
            # exactly once against the target.
            with self._catalog._move_lock:
                # Probe target writability first so a foreign lock is reported
                # within the short busy timeout, before any catch-up work.
                if not self._target_takes_writes(self._target):
                    raise MoveError(
                        'target_unavailable',
                        'target cannot accept a write transaction')
                # Refresh the snapshot so it contains every source write
                # committed before the hand-off.  The same lock is held
                # across the catch-up, flip and state-file commit, making
                # this one unambiguous hand-off point: requests wait here,
                # then execute exactly once against the target.
                self._refresh_snapshot()
                diff_bytes, _diff_count = self._measure_diff(self._target)
                if diff_bytes > PROMOTE_DIFF_BUDGET:
                    raise MoveError(
                        'not_ready',
                        f'{diff_bytes} bytes still pending; run prepare()')
                self._reconcile_locked(self._target)
                if not self._target_matches_snapshot(self._target):
                    raise MoveError(
                        'target_unavailable',
                        'target verification after catch-up failed')
                self._catalog.flip_to(self._target)
                try:
                    self._persist_state('promoted')
                except OSError as error:
                    # Roll the flip back rather than announce a lost
                    # migration; no business write could have landed yet.
                    self._catalog.flip_to(self._source)
                    raise MoveError('io_error', str(error)) from error
                self._promoted = True

            self._close_snapshot()
            return self._target

    # -- path/state validation ---------------------------------------------

    @staticmethod
    def _require_existing_file(path, label):
        if path is None or os.fspath(path) == '':
            raise ValueError(f'invalid {label} path')
        resolved = Path(os.path.abspath(os.fspath(path)))
        if resolved.exists() and not resolved.is_file():
            raise ValueError(f'{label} is not a regular file: {resolved}')
        if not resolved.parent.is_dir():
            raise ValueError(
                f'{label} parent directory does not exist: {resolved.parent}')
        return str(resolved)

    def _validate_target(self, target):
        if target is None or os.fspath(target) == '':
            raise ValueError('target path is required')
        candidate = Path(os.path.abspath(os.fspath(target)))
        if not candidate.parent.is_dir():
            raise ValueError(
                f'target parent directory does not exist: {candidate.parent}')
        if candidate.is_dir():
            raise ValueError(f'target is a directory: {candidate}')
        try:
            if candidate.exists() and os.path.samefile(
                    candidate, self._source):
                raise ValueError('target must differ from source')
        except OSError:
            pass
        if str(candidate) == self._source:
            raise ValueError('target must differ from source')
        if self._target is not None and str(candidate) != self._target:
            raise ValueError(
                'a different target was already registered for this '
                f'migration: {self._target}')
        if candidate.exists():
            if not candidate.is_file():
                raise ValueError(f'target is not a regular file: {candidate}')
            if self._target is None:
                # Never touch a file we do not own.
                raise ValueError(
                    f'target path is occupied by an existing file: {candidate}')
        elif self._target is None:
            # A missing main database with a live SQLite sidecar at the same
            # base name is still an occupied, foreign path: leave it alone.
            for suffix in ('-wal', '-shm', '-journal'):
                sidecar = Path(str(candidate) + suffix)
                if sidecar.exists():
                    raise ValueError(
                        'target path is occupied by an existing SQLite '
                        f'sidecar: {sidecar}')
        return str(candidate)

    def _load_state(self):
        if not self._state_path.is_file():
            return {}
        try:
            with open(self._state_path, 'r', encoding='utf-8') as handle:
                state = json.load(handle)
        except (OSError, ValueError) as error:
            raise MoveError('io_error',
                            f'unreadable migration state: {error}') from error
        if not isinstance(state, dict):
            raise MoveError('io_error', 'malformed migration state')
        stored_source = state.get('source')
        if stored_source != self._source:
            raise ValueError(
                'control directory was initialized for a different source: '
                f'{stored_source!r}')
        return state

    def _persist_state(self, stage):
        payload = {
            'source': self._source,
            'target': self._target,
            'stage': stage,
        }
        tmp = self._state_path.with_name(_STATE_FILE + '.tmp')
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle, separators=(',', ':'))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self._state_path)
        self._state = payload

    # -- WAL / snapshot management -----------------------------------------

    @staticmethod
    def _enable_wal(path):
        # Opening a missing path creates an empty database, mirroring the
        # original Catalog/demo.serve behaviour.
        with closing(sqlite3.connect(path, timeout=10)) as conn:
            mode = conn.execute('PRAGMA journal_mode=WAL').fetchone()[0]
            if mode.lower() != 'wal':
                raise MoveError(
                    'io_error', f'source cannot switch to WAL: {mode}')
            conn.execute('PRAGMA wal_autocheckpoint=0')
            conn.commit()

    def _open_source_connection(self):
        try:
            conn = sqlite3.connect(self._source, timeout=10,
                                   check_same_thread=False)
        except sqlite3.DatabaseError as error:
            raise MoveError('io_error',
                            f'cannot open source: {error}') from error
        conn.execute('PRAGMA wal_autocheckpoint=0')
        return conn

    def _close_snapshot(self):
        if self._snapshot_conn is not None:
            try:
                self._snapshot_conn.close()
            except sqlite3.DatabaseError:
                pass
            self._snapshot_conn = None

    def _refresh_snapshot(self):
        """Return a connection whose open read transaction is a fixed view."""
        if self._snapshot_conn is None:
            conn = self._open_source_connection()
        else:
            conn = self._snapshot_conn
            try:
                conn.commit()  # end the previous read transaction
            except sqlite3.DatabaseError:
                try:
                    conn.close()
                except sqlite3.DatabaseError:
                    pass
                conn = self._open_source_connection()
        try:
            conn.execute('BEGIN')
            # Force the snapshot to materialize.
            conn.execute('SELECT count(*) FROM sqlite_master').fetchone()
        except sqlite3.DatabaseError as error:
            conn.close()
            raise MoveError('io_error',
                            f'cannot read source snapshot: {error}') from error
        self._snapshot_conn = conn
        return conn

    # -- baseline copy (ordinary file I/O) ---------------------------------

    def _baseline_copy(self, target_path):
        # Freeze the main database file at one coherent point.  WAL readers
        # keep working; writers take the migration lock only for this short
        # checkpoint.  Automatic checkpoints are disabled on every connection
        # we own, so the file stays stable for the copy afterwards.
        if self._source_available:
            with self._catalog._move_lock:
                with closing(self._open_source_connection()) as conn:
                    status = conn.execute(
                        'PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
                if status and status[0] not in (0, 1):
                    raise MoveError('io_error',
                                    f'source checkpoint failed: {status}')
        tmp_path = target_path + _COPY_SUFFIX
        try:
            with open(self._source, 'rb') as src, \
                    open(tmp_path, 'wb') as dst:
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk:
                        break
                    dst.write(chunk)
                dst.flush()
                os.fsync(dst.fileno())
            os.replace(tmp_path, target_path)
        except OSError as error:
            self._silent_unlink(tmp_path)
            raise MoveError('io_error',
                            f'baseline copy failed: {error}') from error

    def _initialize_target(self, target_path):
        try:
            # Catalog() creates the schema and clears process-local view
            # rows; switch the target back to the rollback journal so it is
            # a self-contained database without WAL sidecars.
            catalog = Catalog(target_path)
            with catalog._connect() as conn:
                mode = conn.execute(
                    'PRAGMA journal_mode=DELETE').fetchone()[0]
                if str(mode).lower() != 'delete':
                    raise MoveError(
                        'io_error',
                        f'target cannot use the rollback journal: {mode}')
                conn.execute('PRAGMA integrity_check').fetchone()
        except (sqlite3.DatabaseError, OSError) as error:
            self._remove_own_target(target_path)
            raise MoveError('target_unavailable',
                            f'target cannot be opened: {error}') from error

    def _target_is_healthy(self, target_path, allow_missing=False):
        if not Path(target_path).exists():
            return allow_missing
        try:
            with closing(sqlite3.connect(
                    target_path, timeout=TARGET_LOCK_TIMEOUT,
                    check_same_thread=False)) as conn:
                row = conn.execute('PRAGMA integrity_check').fetchone()
                if not row or row[0] != 'ok':
                    return False
                conn.execute(
                    'SELECT count(*) FROM sqlite_master').fetchone()
        except (sqlite3.DatabaseError, OSError):
            return False
        return True

    def _remove_own_target(self, target_path):
        for suffix in ('', '-wal', '-shm', _COPY_SUFFIX, '-journal'):
            self._silent_unlink(target_path + suffix)

    @staticmethod
    def _silent_unlink(path):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    # -- target connections used by reconciliation -------------------------

    @staticmethod
    def _connect_target(target_path):
        try:
            conn = sqlite3.connect(
                target_path, timeout=TARGET_LOCK_TIMEOUT,
                check_same_thread=False)
        except sqlite3.DatabaseError as error:
            raise MoveError('target_unavailable', str(error)) from error
        return conn

    @staticmethod
    def _target_error(error):
        message = str(error).lower()
        if 'locked' in message or 'busy' in message:
            return MoveError('target_unavailable',
                             'target is locked by another connection')
        return MoveError('target_unavailable', f'target failure: {error}')

    def _target_takes_writes(self, target_path):
        """Verify the target opens, takes a write lock and writes pages."""
        # A zero-timeout probe detects a foreign write-holder immediately
        # instead of spending the full busy timeout.
        try:
            probe = sqlite3.connect(
                target_path, timeout=0, check_same_thread=False)
        except sqlite3.DatabaseError:
            return False
        try:
            probe.execute('BEGIN IMMEDIATE')
        except sqlite3.DatabaseError:
            probe.close()
            return False
        try:
            # A temp table proves the connection can genuinely write pages;
            # it is rolled back so nothing persistent remains.
            probe.execute('CREATE TEMP TABLE _move_probe (note BLOB)')
            probe.execute('INSERT INTO _move_probe VALUES (?)', (b'probe',))
            probe.rollback()
        except sqlite3.DatabaseError:
            try:
                probe.rollback()
            except sqlite3.DatabaseError:
                pass
            probe.close()
            return False
        probe.close()
        return True

    # -- diff measurement and reconciliation -------------------------------
    #
    # The fixture database can hold ~12 MiB of 64 KiB bodies, so the
    # promote() path must never scan every BLOB: versions identify changed
    # rows and only those rows are fetched in full.  ``length(body)`` reads
    # the record header without walking SQLite overflow chains.

    @staticmethod
    def _document_versions(conn):
        return dict(conn.execute('SELECT key, version FROM documents'))

    @staticmethod
    def _document_lengths(conn):
        return dict(conn.execute(
            'SELECT key, length(body) FROM documents'))

    @staticmethod
    def _release_ids(conn):
        return {row[0] for row in conn.execute('SELECT id FROM releases')}

    def _changed_documents(self, snapshot, target):
        source_versions = self._document_versions(snapshot)
        target_versions = self._document_versions(target)
        return [key for key, version in source_versions.items()
                if target_versions.get(key) != version], source_versions

    def _measure_diff(self, target_path):
        snapshot = self._snapshot_conn
        try:
            with closing(self._connect_target(target_path)) as target:
                changed, _versions = self._changed_documents(snapshot, target)
                lengths = self._document_lengths(snapshot)
                pending_bytes = sum(lengths.get(key) or 0 for key in changed)

                missing_releases = self._release_ids(snapshot) \
                    - self._release_ids(target)
                release_sizes = dict(snapshot.execute(
                    'SELECT id, length(request_bytes) + length(receipt_bytes) '
                    'FROM releases'))
                pending_bytes += sum(
                    release_sizes.get(rid, 0) for rid in missing_releases)
        except sqlite3.DatabaseError as error:
            raise self._target_error(error) from error
        return pending_bytes, len(changed) + len(missing_releases)

    def _reconcile(self, target_path):
        try:
            with closing(self._connect_target(target_path)) as target:
                self._reconcile_into(target)
        except sqlite3.DatabaseError as error:
            raise self._target_error(error) from error

    def _reconcile_locked(self, target_path):
        """Reconcile while the caller holds the migration write lock."""
        target = self._connect_target(target_path)
        try:
            self._reconcile_into(target)
        except sqlite3.DatabaseError as error:
            raise self._target_error(error) from error
        finally:
            target.close()

    def _reconcile_into(self, target):
        snapshot = self._snapshot_conn

        changed, _versions = self._changed_documents(snapshot, target)
        pending = 0
        target.execute('BEGIN IMMEDIATE')
        for key in changed:
            _dkey, version, body, active, deps = snapshot.execute(
                'SELECT key, version, body, active, deps FROM documents '
                'WHERE key=?', (key,)).fetchone()
            target.execute(
                'INSERT INTO documents(key, version, body, active, deps) '
                'VALUES (?, ?, ?, ?, ?) '
                'ON CONFLICT(key) DO UPDATE SET version=excluded.version, '
                'body=excluded.body, active=excluded.active, deps=excluded.deps',
                (key, version, body, active, deps))
            pending += 1
            if pending >= RECONCILE_CHUNK:
                target.commit()
                target.execute('BEGIN IMMEDIATE')
                pending = 0

        missing_releases = self._release_ids(snapshot) \
            - self._release_ids(target)
        for rid in missing_releases:
            _release_id, request_bytes, receipt_bytes = snapshot.execute(
                'SELECT id, request_bytes, receipt_bytes FROM releases '
                'WHERE id=?', (rid,)).fetchone()
            target.execute(
                'INSERT OR IGNORE INTO releases(id, request_bytes, '
                'receipt_bytes) VALUES (?, ?, ?)',
                (rid, request_bytes, receipt_bytes))
            pending += 1
            if pending >= RECONCILE_CHUNK:
                target.commit()
                target.execute('BEGIN IMMEDIATE')
                pending = 0
        target.commit()

    def _target_matches_snapshot(self, target_path):
        snapshot = self._snapshot_conn
        try:
            with closing(self._connect_target(target_path)) as target:
                if self._document_versions(snapshot) != \
                        self._document_versions(target):
                    return False
                if self._document_lengths(snapshot) != \
                        self._document_lengths(target):
                    return False
                if self._release_ids(snapshot) != self._release_ids(target):
                    return False
        except sqlite3.DatabaseError:
            return False
        return True
