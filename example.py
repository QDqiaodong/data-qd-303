#!/usr/bin/env python3
"""Minimal runnable example: grouped release, fixed view, read, close.

Run:

    python3 -B example.py

It starts the real loopback HTTP service on an ephemeral port with a SQLite
file in a temporary directory, then walks through the core workflow and the
two recovery cases (stale condition; lost receipt -> idempotent retry).
"""
import base64
import json
import tempfile
from pathlib import Path

import http.client

from demo import serve


def call(port, method, path, obj=None, raw=None, headers=None):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        hdrs = dict(headers or {})
        if raw is not None:
            body = raw
        elif obj is not None:
            body = json.dumps(obj, separators=(',', ':')).encode()
            hdrs.setdefault('Content-Type', 'application/json')
        else:
            body = None
        conn.request(method, path, body, hdrs)
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
    finally:
        conn.close()


def b64(data):
    return base64.b64encode(data).decode()


def main():
    with tempfile.TemporaryDirectory() as temp:
        db_path = Path(temp) / 'example.db'
        with serve(db_path) as port:
            # 1. Create the independent configs with the original PUT entry.
            status, headers, _ = call(
                port, 'PUT', '/config/core', raw=b'core-v1',
                headers={'If-None-Match': '*'})
            assert status == 201
            core_etag = headers['etag']  # '"1"'
            status, headers, _ = call(
                port, 'PUT', '/config/relay', raw=b'relay-v1',
                headers={'If-None-Match': '*'})
            assert status == 201
            relay_etag = headers['etag']  # '"1"'
            print(f'PUT core -> 201 ETag {core_etag}; '
                  f'PUT relay -> 201 ETag {relay_etag}')

            # 2. One release replaces relay and attaches its complete direct
            #    dependency list, pinning core's exact current tag. Both
            #    conditions, body, dependencies and receipt commit together.
            release = {
                'id': 'roll-example-1',
                'changes': [{
                    'key': 'relay',
                    'if_match': relay_etag,   # '"1"', the pre-release tag
                    'body': b64(b'relay-v1'),
                    'requires': [{'key': 'core', 'etag': core_etag}],
                }],
            }
            raw_release = json.dumps(release, separators=(',', ':')).encode()
            status, _h, receipt = call(port, 'POST', '/releases', raw=raw_release)
            print(f'POST /releases -> {status} {receipt.decode()}')
            assert status == 201

            # 3. Open a fixed read view rooted at relay: it contains relay
            #    AND its recursive dependency core, dependencies first and
            #    the smallest ready key first.
            status, _h, data = call(port, 'POST', '/views',
                                    obj={'roots': ['relay']})
            assert status == 201
            view = json.loads(data)
            view_id = view['view']
            print('POST /views -> 201', view['view'],
                  [(e['key'], e['etag']) for e in view['entries']])

            # 4. Loaders fetch one body per request through the pinned view.
            for entry in view['entries']:
                status, headers, body = call(
                    port, 'GET', f"/views/{view_id}/{entry['key']}")
                print(f"GET /views/{view_id}/{entry['key']} -> {status} "
                      f"ETag {headers['etag']} bytes={body!r}")

            # 5. Close the view when the loader is done. Unknown/closed ids
            #    with the same path format also get 204.
            status, _h, _d = call(port, 'DELETE', f'/views/{view_id}')
            print(f'DELETE /views/{view_id} -> {status}')
            status, _h, _d = call(port, 'GET', f'/views/{view_id}/core')
            print(f'GET closed view key -> {status} (404 expected)')

            # 6a. Stale condition: relay now carries tag "2", so a release
            #     conditioned on "1" is rejected with the smallest mismatching
            #     key and the current ETag; nothing changes.
            stale = {'id': 'roll-stale', 'changes': [{
                'key': 'relay', 'if_match': '"1"',
                'body': b64(b'relay-v2'), 'requires': [
                    {'key': 'core', 'etag': '"1"'}]}]}
            status, _h, data = call(port, 'POST', '/releases', obj=stale)
            print('stale release ->', status, data.decode())
            assert status == 412

            # 6b. Lost receipt: retry the EXACT same bytes. The server returns
            #     the original 201 receipt bytes and does not advance versions.
            status, _h, replay = call(port, 'POST', '/releases', raw=raw_release)
            print('retry identical bytes ->', status, replay.decode())
            assert status == 201 and replay == receipt
            status, headers, _d = call(port, 'GET', '/config/relay')
            print(f'GET /config/relay after retry -> ETag {headers["etag"]} '
                  '(still "2"; the replay did not create another generation)')
            assert headers['etag'] == '"2"'

            # 6c. Same successful id with different bytes is a conflict.
            status, _h, data = call(
                port, 'POST', '/releases', raw=raw_release + b' ')
            print('same id, changed bytes ->', status, data.decode())
            assert status == 409

    print('\nExample complete.')


if __name__ == '__main__':
    main()
