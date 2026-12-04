"""Acceptance tests for the online catalog migration (``moving_origin``).

Run together with the original suites::

    python3 -B -m unittest -v

Every scenario drives the real loopback HTTP service exposed by
``MovingOrigin`` and, at the end, the original ``demo.serve`` entry point.
"""
import base64
import hashlib
import http.client
import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from conditional_origin import Catalog
from demo import serve
from moving_origin import MoveError, MovingOrigin, _read_io_counters


def b64(data):
    return base64.b64encode(data).decode('ascii')


def call(port, method, path, obj=None, raw=None, headers=None):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
    try:
        hdrs = dict(headers or {})
        if raw is not None:
            body = raw
        elif obj is not None:
            body = json.dumps(obj, separators=(',', ':')).encode('utf-8')
            hdrs.setdefault('Content-Type', 'application/json')
        else:
            body = None
        conn.request(method, path, body, hdrs)
        response = conn.getresponse()
        return response.status, {
            k.lower(): v for k, v in response.getheaders()}, response.read()
    finally:
        conn.close()


def put(port, key, body, match=None):
    if match is None:
        headers = {'If-None-Match': '*'}
    else:
        headers = {'If-Match': match}
    return call(port, 'PUT', f'/config/{key}', raw=body, headers=headers)


def get(port, key):
    return call(port, 'GET', f'/config/{key}')


def release(port, release_id, changes):
    obj = {'id': release_id, 'changes': changes}
    raw = json.dumps(obj, separators=(',', ':')).encode('utf-8')
    status, headers, data = call(port, 'POST', '/releases', raw=raw)
    return status, headers, data, raw


def upsert(key, match, body, requires=None):
    return {'key': key, 'if_match': match, 'body': b64(body),
            'requires': requires or []}


def big_body(index):
    seed = f'moving-body-{index:04d}'.encode('ascii')
    out = b''
    counter = 0
    while len(out) < 65536:
        out += hashlib.sha256(seed + counter.to_bytes(4, 'little')).digest()
        counter += 1
    return out[:65536]


class TargetLocker:
    """Independent SQLite connection that holds a target write lock."""

    def __init__(self, path):
        self.conn = sqlite3.connect(path, timeout=0)
        self.conn.execute('BEGIN IMMEDIATE')

    def release(self):
        self.conn.rollback()
        self.conn.close()


def measured(fn):
    r1, w1 = _read_io_counters()
    t1 = time.monotonic()
    result = fn()
    elapsed = time.monotonic() - t1
    r2, w2 = _read_io_counters()
    return result, elapsed, (r2 - r1) + (w2 - w1)


class MigrationAcceptanceTests(unittest.TestCase):
    def _build_fixture(self, port):
        """up, worker (references up v1), spare, retired + a worker view."""
        for key, body in (('up', b'up-1'), ('worker', b'worker-1'),
                          ('spare', b'spare-1'), ('retired', b'retired-1')):
            status, headers, _ = put(port, key, body)
            self.assertEqual(status, 201, key)
            self.assertEqual(headers['etag'], '"1"')

        # worker references the first version of up.
        status, headers, data, _ = release(port, 'roll-bind-worker', [
            upsert('worker', '"1"', b'worker-2',
                   [{'key': 'up', 'etag': '"1"'}])])
        self.assertEqual(status, 201, data)
        worker_etag = '"2"'

        status, headers, data = call(
            port, 'POST', '/views', obj={'roots': ['worker']})
        self.assertEqual(status, 201, data)
        view = json.loads(data)
        self.assertEqual([e['key'] for e in view['entries']],
                         ['up', 'worker'])
        return view['view'], worker_etag

    def test_scenario_1_lock_failures_still_confirm_on_source(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'source' / 'config.db'
            control = root / 'control'
            target = root / 'target' / 'config.db'
            source.parent.mkdir()
            target.parent.mkdir()

            with MovingOrigin(source, control) as origin:
                port = origin.port
                view_id, worker_etag = self._build_fixture(port)

                # 192 distinct high-entropy 64 KiB bodies.
                bodies = [big_body(i) for i in range(192)]
                for i, body in enumerate(bodies):
                    status, _h, data = put(
                        port, f'bulk{i:03d}', body)
                    self.assertEqual(status, 201, data)

                # During the first prepare: one grouped release and one
                # plain PUT must succeed through the still-active source.
                def on_copy_started():
                    status, _h, data, _raw = release(
                        port, 'roll-prepare-callback', [
                            upsert('up', '"1"', b'up-2'),
                            upsert('worker', worker_etag, b'worker-3',
                                   [{'key': 'up', 'from_release': True}]),
                        ])
                    self.assertEqual(status, 201, data)
                    status, headers, data = put(
                        port, 'spare', b'spare-2', '"1"')
                    self.assertEqual(status, 200, data)
                    self.assertEqual(headers['etag'], '"2"')

                self.assertIsNone(
                    origin.prepare(target, on_copy_started=on_copy_started))

                # Independent connection locks the target write path.
                locker = TargetLocker(target)

                # Both writes while the target stays locked must be confirmed
                # by the source within a combined two-second budget.
                t0 = time.monotonic()

                # Grouped update of up/worker plus removal of retired.
                status, _h, data, locked_group_raw = release(
                    port, 'roll-while-locked', [
                        upsert('up', '"2"', b'up-3'),
                        upsert('worker', '"3"', b'worker-4',
                               [{'key': 'up', 'from_release': True}]),
                        {'key': 'retired', 'if_match': '"1"',
                         'remove': True},
                    ])
                self.assertEqual(status, 201, data)
                locked_receipt = data

                # Plain PUT to spare while the target is locked.
                status, headers, data = put(
                    port, 'spare', b'spare-3', '"2"')
                two_writes_elapsed = time.monotonic() - t0
                self.assertEqual(status, 200, data)
                self.assertEqual(headers['etag'], '"3"')
                self.assertLess(two_writes_elapsed, 2.0)

                # promote() must fail quickly with target_unavailable.
                (error, promote_elapsed, _io), = [measured(
                    lambda: self._capture_move_error(origin.promote))]
                self.assertEqual(error.reason, 'target_unavailable')
                self.assertLess(promote_elapsed, 2.0)

                # The source still serves the just-confirmed state.
                status, headers, data = get(port, 'up')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"3"', b'up-3'))
                status, headers, data = get(port, 'worker')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"4"', b'worker-4'))
                status, _h, _d = get(port, 'retired')
                self.assertEqual(status, 404)
                status, headers, data = get(port, 'spare')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"3"', b'spare-3'))

                # A new key can still be created on the source.
                status, headers, data = put(port, 'fallback', b'fallback-1')
                self.assertEqual(status, 201, data)
                self.assertEqual(headers['etag'], '"1"')

                # The old view remains pinned to the original bodies.
                status, headers, data = call(
                    port, 'GET', f'/views/{view_id}/up')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"1"', b'up-1'))
                status, headers, data = call(
                    port, 'GET', f'/views/{view_id}/worker')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"2"', b'worker-2'))

                locker.release()

                # Resume the same migration.
                origin.prepare(target)

                # Only a small tail batch remains.
                status, _h, data, tail_raw = release(port, 'roll-tail', [
                    upsert('up', '"3"', b'up-4'),
                    upsert('worker', '"4"', b'worker-5',
                           [{'key': 'up', 'from_release': True}]),
                ])
                self.assertEqual(status, 201, data)
                tail_receipt = data
                status, headers, data = put(port, 'spare', b'spare-4', '"3"')
                self.assertEqual((status, headers['etag']), (200, '"4"'))

                (new_path, promote_elapsed, promote_io), = [measured(
                    origin.promote)]
                self.assertEqual(new_path, str(target.resolve()))
                self.assertLess(promote_elapsed, 2.0)
                self.assertLess(promote_io, 4 * 1024 * 1024)
                print(f'\n[metrics] successful promote: '
                      f'{promote_elapsed * 1000:.1f} ms, '
                      f'{promote_io / 1024:.1f} KiB rchar+wchar')
                print('[metrics] while target was locked, source confirmed: '
                      'release roll-while-locked (up "3", worker "4", '
                      'retired removed), PUT spare "3", PUT fallback "1"; '
                      'promote reported target_unavailable in <2s')

                # The same address keeps serving; the target now owns writes.
                status, headers, data = get(port, 'up')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"4"', b'up-4'))
                status, headers, data = get(port, 'worker')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"5"', b'worker-5'))
                status, headers, data = get(port, 'spare')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"4"', b'spare-4'))
                status, headers, data = get(port, 'fallback')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"1"', b'fallback-1'))

                # Replaying the release confirmed while the target was
                # locked returns the same receipt without advancing tags.
                status, _h, data = call(
                    port, 'POST', '/releases', raw=locked_group_raw)
                self.assertEqual(status, 201)
                self.assertEqual(data, locked_receipt)
                status, _h, data = call(port, 'POST', '/releases',
                                        raw=tail_raw)
                self.assertEqual(status, 201)
                self.assertEqual(data, tail_receipt)
                status, headers, _d = get(port, 'up')
                self.assertEqual(headers['etag'], '"4"')
                status, headers, _d = get(port, 'worker')
                self.assertEqual(headers['etag'], '"5"')

                # Recreate retired: tags must not be reused.  The key
                # already consumed versions 1 (create) and 2 (removal), so
                # recreation must take version 3 rather than reusing "1".
                status, headers, data = put(port, 'retired', b'retired-2')
                self.assertEqual(status, 201)
                self.assertEqual(headers['etag'], '"3"')

                # A matching-tag PUT to up is still blocked by worker's pin.
                status, headers, data = put(port, 'up', b'up-blocked', '"4"')
                self.assertEqual(status, 409)
                self.assertEqual(json.loads(data),
                                 {'error': 'dependency_conflict'})
                status, headers, data = get(port, 'up')
                self.assertEqual((headers['etag'], data),
                                 ('"4"', b'up-4'))

                # The old view is still served inside this process.
                status, headers, data = call(
                    port, 'GET', f'/views/{view_id}/up')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"1"', b'up-1'))

                # The 192 large bodies survived with exact bytes.
                for i, body in enumerate(bodies):
                    status, _h, data = get(port, f'bulk{i:03d}')
                    self.assertEqual(status, 200)
                    self.assertEqual(data, body)

                self._view_id = view_id
                self._target = target
                self._source = source

            # Take the source disk location offline.
            moved_root = root / 'moved-source'
            moved_root.mkdir()
            for suffix in ('', '-wal', '-shm', '-journal'):
                candidate = Path(str(source) + suffix)
                if candidate.exists():
                    candidate.rename(moved_root / candidate.name)

            # Reopen with the original source path unavailable.
            with MovingOrigin(source, control) as origin:
                port = origin.port
                status, headers, data = get(port, 'up')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"4"', b'up-4'))
                status, headers, data = get(port, 'fallback')
                self.assertEqual(data, b'fallback-1')
                status, _h, data = get(port, 'bulk000')
                self.assertEqual(status, 200)
                self.assertEqual(data, bodies[0])

                # Old view ids are invalid after a restart.
                status, _h, _d = call(
                    port, 'GET', f'/views/{self._view_id}/up')
                self.assertEqual(status, 404)

                # Current state remains writable.
                status, headers, data = put(
                    port, 'new-after-restart', b'fresh')
                self.assertEqual((status, headers['etag']), (201, '"1"'))

            # The promoted target must work standalone through demo.serve.
            with serve(target) as port:
                status, headers, data = get(port, 'up')
                self.assertEqual((headers['etag'], data), ('"4"', b'up-4'))
                status, headers, data = get(port, 'retired')
                self.assertEqual((headers['etag'], data), ('"3"', b'retired-2'))
                status, _h, data = call(
                    port, 'POST', '/releases', raw=locked_group_raw)
                self.assertEqual(status, 201)
                self.assertEqual(data, locked_receipt)
                status, headers, _d = put(port, 'up', b'blocked-again', '"4"')
                self.assertEqual(status, 409)
                status, headers, data = put(
                    port, 'new-after-restart', b'fresh-2', '"1"')
                self.assertEqual((status, headers['etag']), (200, '"2"'))

    @staticmethod
    def _capture_move_error(fn):
        try:
            fn()
        except MoveError as error:
            return error
        raise AssertionError('MoveError was not raised')

    def test_scenario_2_promote_retry_and_standalone_demo_serve(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'source' / 'config.db'
            control = root / 'control'
            target = root / 'target' / 'config.db'
            source.parent.mkdir()
            target.parent.mkdir()

            with MovingOrigin(source, control) as origin:
                port = origin.port
                put(port, 'alpha', b'alpha-1')
                origin.prepare(target)
                put(port, 'alpha', b'alpha-2', '"1"')
                first = origin.promote()
                self.assertEqual(first, str(target.resolve()))
                # Retrying the completed promotion is idempotent.
                second = origin.promote()
                self.assertEqual(second, first)
                with self.assertRaises(MoveError) as caught:
                    origin.prepare(target)
                self.assertEqual(caught.exception.reason, 'already_promoted')

            with MovingOrigin(source, control) as origin:
                port = origin.port
                status, headers, data = get(port, 'alpha')
                self.assertEqual((headers['etag'], data),
                                 ('"2"', b'alpha-2'))

    def test_scenario_3_prepare_without_promotion_restarts_on_source(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'source' / 'config.db'
            control = root / 'control'
            target = root / 'target' / 'config.db'
            source.parent.mkdir()
            target.parent.mkdir()

            with MovingOrigin(source, control) as origin:
                port = origin.port
                put(port, 'stays', b'stays-1')
                origin.prepare(target)
                put(port, 'stays', b'stays-2', '"1"')

            # Reopen without a promotion: the source remains the active
            # database and the prepared target is ignored.
            with MovingOrigin(source, control) as origin:
                port = origin.port
                status, headers, data = get(port, 'stays')
                self.assertEqual((headers['etag'], data),
                                 ('"2"', b'stays-2'))
                put(port, 'stays', b'stays-3', '"2"')

                # The same target can be prepared again, rebuilding the
                # stale copy from scratch.
                origin.prepare(target)
                origin.prepare(target)
                new_path = origin.promote()
                self.assertEqual(new_path, str(target.resolve()))
                status, headers, data = get(port, 'stays')
                self.assertEqual((headers['etag'], data),
                                 ('"3"', b'stays-3'))

    def test_promote_without_preparation_is_not_ready(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'config.db'
            control = root / 'control'
            control.mkdir(exist_ok=True)
            with MovingOrigin(source, control) as origin:
                put(origin.port, 'k', b'v')
                with self.assertRaises(MoveError) as caught:
                    origin.promote()
                self.assertEqual(caught.exception.reason, 'not_ready')

                # A large pending difference also yields not_ready quickly.
                target = root / 'target.db'
                origin.prepare(target)
                for i in range(8):
                    put(origin.port, f'heavy{i}', big_body(i))
                with self.assertRaises(MoveError) as caught:
                    origin.promote()
                self.assertEqual(caught.exception.reason, 'not_ready')
                # Source stays active and writable.
                status, headers, _ = put(origin.port, 'k', b'v2', '"1"')
                self.assertEqual(status, 200)

    def test_invalid_paths_and_foreign_files_are_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'config.db'
            control = root / 'control'
            control.mkdir(exist_ok=True)
            foreign = root / 'foreign.db'
            foreign.write_bytes(b'not a sqlite database')

            with MovingOrigin(source, control) as origin:
                put(origin.port, 'seed', b'seed-1')

                target = root / 'nope' / 'target.db'
                with self.assertRaises(ValueError):
                    origin.prepare(target)  # missing parent directory

                with self.assertRaises(ValueError):
                    origin.prepare(foreign)  # occupied by an existing file
                self.assertEqual(foreign.read_bytes(),
                                 b'not a sqlite database')

                with self.assertRaises(ValueError):
                    origin.prepare(source)  # same file as the source

                # A missing main target with a foreign SQLite sidecar is an
                # occupied path and must be left untouched.
                sidecar_target = root / 'side.db'
                sidecar = Path(str(sidecar_target) + '-wal')
                sidecar.write_bytes(b'foreign-sidecar-bytes')
                with self.assertRaises(ValueError):
                    origin.prepare(sidecar_target)
                self.assertEqual(sidecar.read_bytes(),
                                 b'foreign-sidecar-bytes')

            # Constructor validation.
            with self.assertRaises(ValueError):
                MovingOrigin(root / 'missing' / 'config.db',
                             root / 'control-2')

    def test_target_failure_during_prepare_keeps_source_healthy(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'source' / 'config.db'
            control = root / 'control'
            target = root / 'target' / 'config.db'
            source.parent.mkdir()
            target.parent.mkdir()

            with MovingOrigin(source, control) as origin:
                port = origin.port
                put(port, 'a', b'a-1')
                origin.prepare(target)
                put(port, 'a', b'a-2', '"1"')

                # An independent connection locks the target; the catch-up
                # prepare must fail as target_unavailable without affecting
                # source writes.
                locker = TargetLocker(target)
                with self.assertRaises(MoveError) as caught:
                    origin.prepare(target)
                self.assertEqual(caught.exception.reason,
                                 'target_unavailable')
                locker.release()

                status, headers, data = put(port, 'a', b'a-3', '"2"')
                self.assertEqual((status, headers['etag']), (200, '"3"'))
                status, headers, data = get(port, 'a')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"3"', b'a-3'))

                # A corrupted own target is rebuilt from scratch on the next
                # prepare, and the migration can then complete.
                target.write_bytes(b'broken database contents')
                origin.prepare(target)
                new_path = origin.promote()
                self.assertEqual(new_path, str(target.resolve()))
                status, headers, data = get(port, 'a')
                self.assertEqual((headers['etag'], data), ('"3"', b'a-3'))


if __name__ == '__main__':
    unittest.main(verbosity=2)
