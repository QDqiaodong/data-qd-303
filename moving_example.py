#!/usr/bin/env python3
"""Minimal runnable online-migration example.

Run:

    python3 -B moving_example.py

It starts the real loopback HTTP origin backed by a SQLite catalog, performs
the prepare -> (optional repeated prepare) -> promote dance while ordinary
PUTs and grouped releases keep being acknowledged, then shows the source
directory being reclaimed after a successful switch.
"""
import base64
import http.client
import json
import tempfile
from pathlib import Path

from moving_origin import MoveError, MovingOrigin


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


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        source = root / 'old-disk' / 'config.db'
        control = root / 'move-control'          # survives source reclaim
        target = root / 'new-disk' / 'config.db'
        source.parent.mkdir()
        target.parent.mkdir()

        with MovingOrigin(source, control) as origin:
            port = origin.port

            # Business traffic on the original (source) database.
            status, headers, _ = call(
                port, 'PUT', '/config/up', raw=b'up-v1',
                headers={'If-None-Match': '*'})
            print(f'PUT up on source -> {status} {headers["etag"]}')

            # First prepare: copy the baseline while serving. The callback
            # runs once some baseline bytes are already on the target, and
            # its writes are acknowledged normally through the active source.
            def on_copy_started():
                status, _h, _ = call(
                    port, 'PUT', '/config/up', raw=b'up-v2',
                    headers={'If-Match': '"1"'})
                print(f'write inside prepare callback -> {status}')

            origin.prepare(target, on_copy_started=on_copy_started)
            print('first prepare complete')

            # More writes always land on the still-active source. If a
            # promote() reports not_ready, simply prepare() again to catch
            # the new difference, then retry the promotion.
            status, _h, _ = call(
                port, 'PUT', '/config/spare', raw=b'spare-v1',
                headers={'If-None-Match': '*'})
            print(f'PUT spare after prepare -> {status}')

            try:
                new_path = origin.promote()
            except MoveError as error:
                print(f'promote declined: {error.reason}; preparing again')
                origin.prepare(target)
                new_path = origin.promote()
            print(f'promoted; active database is now {new_path}')

            # From this point new writes are confirmed by the target.
            status, headers, _ = call(
                port, 'PUT', '/config/spare', raw=b'spare-v2',
                headers={'If-Match': '"1"'})
            print(f'PUT spare after switch -> {status} {headers["etag"]}')

        # Only after a successful promotion (and after the service has been
        # stopped or reopened against the target) is it safe to reclaim the
        # source disk. The control directory must stay until the migration is
        # fully finished because it records which database is active.
        for sidecar in ('', '-wal', '-shm'):
            stale = Path(str(source) + sidecar)
            if stale.exists():
                stale.unlink()
        print('source database files reclaimed')

        # Reopen with the original source path already gone: the persisted
        # operation state points the service straight at the target.
        with MovingOrigin(source, control) as origin:
            status, headers, data = call(origin.port, 'GET', '/config/up')
            print(f'reopened on target: up -> {headers["etag"]} {data!r}')
            status, headers, data = call(
                origin.port, 'GET', '/config/spare')
            print(f'reopened on target: spare -> {headers["etag"]} {data!r}')

    print('\nMigration example complete.')


if __name__ == '__main__':
    main()
