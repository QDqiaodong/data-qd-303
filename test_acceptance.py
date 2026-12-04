"""Acceptance tests for atomic releases and pinned read views.

Run together with the original regression suite::

    python3 -B -m unittest -v

Every scenario drives the real loopback HTTP service from ``demo.serve``.
"""
import base64
import hashlib
import http.client
import json
import socket
import tracemalloc
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from conditional_origin import (
    Catalog, ReleaseLimit, parse_release,
)
from demo import serve


def b64(data):
    return base64.b64encode(data).decode('ascii')


def call_http(port, method, path, obj=None, raw=None, headers=None):
    """One real loopback HTTP call. Returns (status, lower-header dict, body)."""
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
        data = response.read()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, data
    finally:
        conn.close()


def raw_post_headers_then_close(port, path, raw):
    """Send a POST, read only the response headers, then close without reading
    the receipt body (client lost the receipt)."""
    sock = socket.create_connection(('127.0.0.1', port), timeout=10)
    try:
        request_bytes = (
            f'POST {path} HTTP/1.1\r\n'
            f'Host: 127.0.0.1:{port}\r\n'
            'Content-Type: application/json\r\n'
            f'Content-Length: {len(raw)}\r\n'
            'Connection: close\r\n\r\n').encode('ascii') + raw
        sock.sendall(request_bytes)
        buffer = b''
        while b'\r\n\r\n' not in buffer:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buffer += chunk
        head = buffer.split(b'\r\n\r\n', 1)[0]
        status_line = head.split(b'\r\n', 1)[0].decode('ascii', 'replace')
        return status_line, head
    finally:
        sock.close()


def chain_body(index):
    """Repeatable distinct 64 KiB high-entropy-looking bytes."""
    seed = f'chain-body-{index:02d}'.encode('ascii')
    out = b''
    counter = 0
    while len(out) < 65536:
        out += hashlib.sha256(seed + counter.to_bytes(4, 'little')).digest()
        counter += 1
    return out[:65536]


# ---------------------------------------------------------------------------
# Scenario 1: dependency grouping, blocked PUT, stale/cycle releases, unlink,
# pinned old view vs new view, removal and recreate with non-reused ETags.
# ---------------------------------------------------------------------------

def scenario_lifecycle(db_path, log):
    bodies = {
        'core': b'CORE-ORIGINAL-BODY-0001',
        'relay': b'RELAY-ORIGINAL-BODY-0002',
        'limits': b'LIMITS-ORIGINAL-BODY-0003',
        'spare': b'SPARE-ORIGINAL-BODY-0004',
    }
    with serve(db_path) as port:
        etags = {}
        for key, body in bodies.items():
            status, headers, data = call_http(
                port, 'PUT', f'/config/{key}', raw=body,
                headers={'If-None-Match': '*'})
            assert status == 201, (key, status, data)
            etags[key] = headers['etag']
            assert etags[key] == '"1"'

        release_one = {
            'id': 'roll-deps-1',
            'changes': [
                {'key': 'relay', 'if_match': etags['relay'],
                 'body': b64(bodies['relay']),
                 'requires': [{'key': 'core', 'etag': etags['core']}]},
                {'key': 'limits', 'if_match': etags['limits'],
                 'body': b64(bodies['limits']),
                 'requires': [{'key': 'relay', 'from_release': True}]},
            ],
        }
        status, _h, data = call_http(port, 'POST', '/releases', obj=release_one)
        assert status == 201, (status, data)
        receipt_one = json.loads(data)
        assert receipt_one == {
            'id': 'roll-deps-1',
            'changes': [
                {'key': 'limits', 'etag': '"2"'},
                {'key': 'relay', 'etag': '"2"'},
            ]}, receipt_one
        log.append(('release roll-deps-1 -> 201', receipt_one))

        status, _h, data = call_http(port, 'POST', '/views', obj={'roots': ['limits']})
        assert status == 201, (status, data)
        view_one = json.loads(data)
        vid_old = view_one['view']
        entries = view_one['entries']
        assert [e['key'] for e in entries] == ['core', 'relay', 'limits'], entries
        assert [(e['key'], e['etag']) for e in entries] == [
            ('core', '"1"'), ('relay', '"2"'), ('limits', '"2"')]
        log.append(('view limits order', [e['key'] for e in entries]))

        for key in ('core', 'relay', 'limits'):
            status, headers, data = call_http(port, 'GET', f'/views/{vid_old}/{key}')
            assert status == 200 and data == bodies[key], key
            assert headers['etag'] == dict(
                (e['key'], e['etag']) for e in entries)[key]
        status, _h, _d = call_http(port, 'GET', f'/views/{vid_old}/spare')
        assert status == 404
        status, _h, data = call_http(port, 'GET', '/config/spare')
        assert status == 200 and data == bodies['spare']

        # Correct-tag PUT on core is blocked by the relay reference.
        status, _h, data = call_http(
            port, 'PUT', '/config/core', raw=b'CORE-PUT-ATTEMPT',
            headers={'If-Match': '"1"'})
        assert status == 409 and json.loads(data) == {
            'error': 'dependency_conflict'}, (status, data)
        log.append(('PUT core with "1" -> 409 dependency_conflict', data.decode()))
        status, headers, data = call_http(port, 'GET', '/config/core')
        assert status == 200 and headers['etag'] == '"1"' and data == bodies['core']

        # Grouped release with one expired condition: exact 412 + smallest key.
        expired = {
            'id': 'roll-expired',
            'changes': [
                {'key': 'relay', 'if_match': '"1"', 'body': b64(bodies['relay']),
                 'requires': [{'key': 'core', 'etag': '"1"'}]},
                {'key': 'limits', 'if_match': '"2"', 'body': b64(bodies['limits']),
                 'requires': [{'key': 'relay', 'etag': '"2"'}]},
            ],
        }
        status, _h, data = call_http(port, 'POST', '/releases', obj=expired)
        assert status == 412, (status, data)
        error = json.loads(data)
        assert error == {
            'error': 'precondition_failed', 'key': 'relay', 'etag': '"2"'}, error
        log.append(('stale-condition release -> 412', error))
        for key, expected_etag in (('core', '"1"'), ('relay', '"2"'),
                                   ('limits', '"2"'), ('spare', '"1"')):
            status, headers, data = call_http(port, 'GET', f'/config/{key}')
            assert headers['etag'] == expected_etag and data == bodies[key], key

        # All tags resolve, but the post graph has core <-> relay cycle
        # (limits' relay pin is refreshed in the same release).
        cycle = {
            'id': 'roll-cycle',
            'changes': [
                {'key': 'core', 'if_match': '"1"', 'body': b64(bodies['core']),
                 'requires': [{'key': 'relay', 'from_release': True}]},
                {'key': 'relay', 'if_match': '"2"', 'body': b64(bodies['relay']),
                 'requires': [{'key': 'core', 'from_release': True}]},
                {'key': 'limits', 'if_match': '"2"', 'body': b64(bodies['limits']),
                 'requires': [{'key': 'relay', 'from_release': True}]},
            ],
        }
        status, _h, data = call_http(port, 'POST', '/releases', obj=cycle)
        assert status == 409 and json.loads(data) == {
            'error': 'dependency_cycle'}, (status, data)
        log.append(('cycle release -> 409 dependency_cycle', data.decode()))
        for key, expected_etag in (('core', '"1"'), ('relay', '"2"'),
                                   ('limits', '"2"')):
            status, headers, data = call_http(port, 'GET', f'/config/{key}')
            assert headers['etag'] == expected_etag and data == bodies[key], key

        # Detach relay from core and refresh limits' relay reference; bodies
        # stay byte-identical.
        unlink = {
            'id': 'roll-unlink',
            'changes': [
                {'key': 'relay', 'if_match': '"2"', 'body': b64(bodies['relay']),
                 'requires': []},
                {'key': 'limits', 'if_match': '"2"', 'body': b64(bodies['limits']),
                 'requires': [{'key': 'relay', 'from_release': True}]},
            ],
        }
        status, _h, data = call_http(port, 'POST', '/releases', obj=unlink)
        assert status == 201, (status, data)
        receipt_unlink = json.loads(data)
        assert receipt_unlink['changes'] == [
            {'key': 'limits', 'etag': '"3"'},
            {'key': 'relay', 'etag': '"3"'},
        ], receipt_unlink
        log.append(('unlink release -> 201', receipt_unlink))

        status, _h, data = call_http(port, 'POST', '/views', obj={'roots': ['limits']})
        assert status == 201, (status, data)
        view_new = json.loads(data)
        vid_new = view_new['view']
        assert [e['key'] for e in view_new['entries']] == ['relay', 'limits'], \
            view_new['entries']
        for key in ('relay', 'limits'):
            status, _h, data = call_http(port, 'GET', f'/views/{vid_new}/{key}')
            assert status == 200 and data == bodies[key]
        status, _h, _d = call_http(port, 'GET', f'/views/{vid_new}/core')
        assert status == 404
        status, headers, data = call_http(port, 'GET', '/config/core')
        assert status == 200 and headers['etag'] == '"1"' and data == bodies['core']

        # The old view is still pinned to the original core.
        status, headers, data = call_http(port, 'GET', f'/views/{vid_old}/core')
        assert status == 200 and headers['etag'] == '"1"' and data == bodies['core']
        status, headers, data = call_http(port, 'GET', f'/views/{vid_old}/relay')
        assert status == 200 and headers['etag'] == '"2"' and data == bodies['relay']

        # Remove core, then recreate it through the original PUT entry point.
        remove_core = {'id': 'roll-remove-core',
                       'changes': [{'key': 'core', 'if_match': '"1"',
                                    'remove': True}]}
        status, _h, data = call_http(port, 'POST', '/releases', obj=remove_core)
        assert status == 201 and json.loads(data)['changes'] == [
            {'key': 'core', 'etag': None}]
        status, _h, _d = call_http(port, 'GET', '/config/core')
        assert status == 404

        rebuilt_core = b'CORE-REBUILT-BODY-9999'
        status, headers, data = call_http(
            port, 'PUT', '/config/core', raw=rebuilt_core,
            headers={'If-None-Match': '*'})
        assert status == 201 and headers['etag'] == '"3"', (status, headers)

        status, headers, data = call_http(port, 'GET', f'/views/{vid_old}/core')
        assert status == 200 and headers['etag'] == '"1"' and data == bodies['core']
        status, headers, _d = call_http(
            port, 'PUT', '/config/core', raw=b'hack', headers={'If-Match': '"1"'})
        assert status == 412 and headers['etag'] == '"3"', (status, headers)
        status, headers, data = call_http(port, 'GET', '/config/core')
        assert data == rebuilt_core and headers['etag'] == '"3"'

        call_http(port, 'DELETE', f'/views/{vid_old}')
        call_http(port, 'DELETE', f'/views/{vid_new}')
    return log


# ---------------------------------------------------------------------------
# Scenario 2a: discarded receipt, restart replay with identical bytes,
# same id / different bytes conflict, views die with the process.
# ---------------------------------------------------------------------------

def scenario_replay_restart(db_path, log):
    release_obj = {
        'id': 'roll-replay-1',
        'changes': [
            {'key': 'relay', 'if_match': '"1"',
             'body': b64(b'RELAY-REPLAY-BODY'), 'requires': []},
        ],
    }
    raw_release = json.dumps(release_obj, separators=(',', ':')).encode('utf-8')
    expected_receipt = json.dumps(
        {'id': 'roll-replay-1',
         'changes': [{'key': 'relay', 'etag': '"2"'}]},
        separators=(',', ':')).encode('utf-8')

    with serve(db_path) as port:
        status, _h, data = call_http(
            port, 'PUT', '/config/core', raw=b'CORE-BODY',
            headers={'If-None-Match': '*'})
        assert status == 201
        status, _h, data = call_http(
            port, 'PUT', '/config/relay', raw=b'RELAY-REPLAY-BODY',
            headers={'If-None-Match': '*'})
        assert status == 201 and _h['etag'] == '"1"'

        status_line, _head = raw_post_headers_then_close(
            port, '/releases', raw_release)
        assert status_line.startswith('HTTP/1.') and ' 201 ' in status_line, \
            status_line
        log.append(('discarded-receipt release headers', status_line.strip()))

        # A view opened in the old process must not survive restart.
        status, _h, data = call_http(port, 'POST', '/views', obj={'roots': ['relay']})
        assert status == 201
        old_view = json.loads(data)['view']
        status, _h, data = call_http(port, 'GET', f'/views/{old_view}/relay')
        assert status == 200 and data == b'RELAY-REPLAY-BODY'

        status, headers, _d = call_http(port, 'GET', '/config/relay')
        assert headers['etag'] == '"2"'

    # Service fully stopped and reopened against the same SQLite file.
    with serve(db_path) as port:
        status, _h, data = call_http(port, 'POST', '/releases', raw=raw_release)
        assert status == 201, (status, data)
        assert data == expected_receipt, (data, expected_receipt)
        log.append(('replay after restart -> 201 original receipt bytes',
                    data.decode()))
        status, headers, data = call_http(port, 'GET', '/config/relay')
        assert headers['etag'] == '"2"' and data == b'RELAY-REPLAY-BODY'
        status, headers, data = call_http(port, 'GET', '/config/core')
        assert headers['etag'] == '"1"' and data == b'CORE-BODY'

        status, _h, data = call_http(port, 'POST', '/releases',
                               raw=raw_release + b'\n')
        assert status == 409 and json.loads(data) == {
            'error': 'release_id_conflict'}, (status, data)
        log.append(('same id changed bytes -> 409 release_id_conflict',
                    data.decode()))

        status, _h, _d = call_http(port, 'GET', f'/views/{old_view}/relay')
        assert status == 404
        status, _h, _d = call_http(port, 'DELETE', f'/views/{old_view}')
        assert status == 204
    return log


# ---------------------------------------------------------------------------
# Scenario 2b: two real clients, same conditions, concurrent two-key release.
# ---------------------------------------------------------------------------

def scenario_concurrent(db_path, log):
    with serve(db_path) as port:
        for key in ('a', 'b'):
            status, _h, _d = call_http(
                port, 'PUT', f'/config/{key}', raw=f'base-{key}'.encode(),
                headers={'If-None-Match': '*'})
            assert status == 201

        bodies = {
            'client-one': {'a': b'WINNER-ONE-A', 'b': b'WINNER-ONE-B'},
            'client-two': {'a': b'WINNER-TWO-A', 'b': b'WINNER-TWO-B'},
        }
        barrier = Barrier(2, timeout=10)
        outcomes = {}

        def publish(client):
            barrier.wait()
            obj = {
                'id': f'roll-concurrent-{client}',
                'changes': [
                    {'key': key, 'if_match': '"1"',
                     'body': b64(bodies[client][key]), 'requires': []}
                    for key in ('a', 'b')
                ],
            }
            return client, call_http(port, 'POST', '/releases', obj=obj)

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(publish, name)
                       for name in ('client-one', 'client-two')]
            for future in futures:
                client, reply = future.result()
                outcomes[client] = reply

        statuses = sorted(reply[0] for reply in outcomes.values())
        assert statuses == [201, 412], outcomes
        winner = next(name for name, reply in outcomes.items()
                      if reply[0] == 201)
        loser_reply = next(reply for reply in outcomes.values()
                           if reply[0] == 412)
        assert json.loads(loser_reply[2]) == {
            'error': 'precondition_failed', 'key': 'a', 'etag': '"2"'}
        log.append(('concurrent releases statuses',
                    {name: reply[0] for name, reply in outcomes.items()}))
        log.append(('loser error', json.loads(loser_reply[2])))
        for key in ('a', 'b'):
            status, _h, data = call_http(port, 'GET', f'/config/{key}')
            assert status == 200 and data == bodies[winner][key], (key, data)
        log.append(('both GET bytes from winner', winner))
    return log


# ---------------------------------------------------------------------------
# Scenario 3: 24 x 64 KiB chain, two views, root update, new view, slot limit,
# and the tracemalloc heap bound measured over exactly the stated window.
# ---------------------------------------------------------------------------

def scenario_chain_views(db_path, log):
    chain_size = 24
    bodies = [chain_body(i) for i in range(chain_size)]
    root_key = f'chain-{chain_size - 1:02d}'

    with serve(db_path) as port:
        changes = []
        for i in range(chain_size):
            key = f'chain-{i:02d}'
            requires = ([{'key': f'chain-{i - 1:02d}', 'from_release': True}]
                        if i > 0 else [])
            changes.append({'key': key, 'if_match': None,
                            'body': b64(bodies[i]), 'requires': requires})
        status, _h, data = call_http(port, 'POST', '/releases',
                                obj={'id': 'roll-chain-24', 'changes': changes})
        assert status == 201, (status, data[:300])
        receipt = json.loads(data)
        assert len(receipt['changes']) == 24
        log.append(('chain release 24 bodies -> 201', f"{len(data)} receipt bytes"))

        # ---- measurement window starts only now (fixture + server ready) ----
        tracemalloc.start()
        base_current, _ = tracemalloc.get_traced_memory()
        try:
            status, _h, data = call_http(port, 'POST', '/views',
                                    obj={'roots': [root_key]})
            assert status == 201, (status, data)
            view_old_one = json.loads(data)
            vid_a = view_old_one['view']
            assert len(view_old_one['entries']) == 24
            assert [e['key'] for e in view_old_one['entries']][0] == 'chain-00'
            assert [e['key'] for e in view_old_one['entries']][-1] == root_key

            status, _h, data = call_http(port, 'POST', '/views',
                                    obj={'roots': [root_key]})
            assert status == 201
            vid_b = json.loads(data)['view']

            new_root_body = chain_body(99)
            update = {
                'id': 'roll-chain-root-update',
                'changes': [
                    {'key': root_key, 'if_match': '"1"',
                     'body': b64(new_root_body),
                     'requires': [{'key': f'chain-{chain_size - 2:02d}',
                                  'etag': '"1"'}]},
                ],
            }
            status, _h, data = call_http(port, 'POST', '/releases', obj=update)
            assert status == 201, (status, data)

            status, _h, data = call_http(port, 'POST', '/views',
                                    obj={'roots': [root_key]})
            assert status == 201, (status, data)
            view_new = json.loads(data)
            vid_c = view_new['view']
            root_entry = next(e for e in view_new['entries']
                              if e['key'] == root_key)
            assert root_entry['etag'] == '"2"', root_entry

            # Key reads inside the measurement window.
            status, headers, data = call_http(port, 'GET', f'/views/{vid_a}/{root_key}')
            assert status == 200 and data == bodies[-1] \
                and headers['etag'] == '"1"'
            status, headers, data = call_http(port, 'GET', f'/views/{vid_c}/{root_key}')
            assert status == 200 and data == new_root_body \
                and headers['etag'] == '"2"'
            status, _h, data = call_http(port, 'GET', f'/views/{vid_a}/chain-00')
            assert status == 200 and data == bodies[0]
            status, _h, data = call_http(port, 'GET', f'/views/{vid_b}/chain-07')
            assert status == 200 and data == bodies[7]
        finally:
            _current, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()

        peak_delta = peak - base_current
        log.append(('tracemalloc peak delta', f'{peak_delta} bytes '
                     f'({peak_delta / 1024:.1f} KiB), limit 1048576'))
        assert peak_delta < 1024 * 1024, peak_delta

        # Four active views (a, b, c + d) then the fifth is rejected.
        status, _h, data = call_http(port, 'POST', '/views',
                                obj={'roots': [root_key]})
        assert status == 201, (status, data)
        vid_d = json.loads(data)['view']
        status, _h, data = call_http(port, 'POST', '/views',
                                obj={'roots': [root_key]})
        assert status == 409 and json.loads(data) == {
            'error': 'view_limit'}, (status, data)
        log.append(('5th active view -> 409 view_limit', data.decode()))

        # Closing one old view frees its slot; its keys become unreadable.
        status, _h, _d = call_http(port, 'DELETE', f'/views/{vid_a}')
        assert status == 204
        status, _h, _d = call_http(port, 'GET', f'/views/{vid_a}/chain-00')
        assert status == 404
        status, _h, data = call_http(port, 'POST', '/views',
                                obj={'roots': [root_key]})
        assert status == 201, (status, data)
        vid_e = json.loads(data)['view']
        log.append(('after close, new view takes freed slot -> 201', vid_e))

        # Other old views remain pinned to the old root.
        status, _h, data = call_http(port, 'GET', f'/views/{vid_b}/{root_key}')
        assert data == bodies[-1]
        status, _h, data = call_http(port, 'GET', f'/views/{vid_c}/{root_key}')
        assert data == new_root_body

        for vid in (vid_b, vid_c, vid_d, vid_e):
            call_http(port, 'DELETE', f'/views/{vid}')
    return log, peak_delta


# ---------------------------------------------------------------------------
# unittest wiring
# ---------------------------------------------------------------------------

class AcceptanceScenarios(unittest.TestCase):
    def test_scenario_1_lifecycle_dependencies_and_pinned_views(self):
        with TemporaryDirectory() as temp:
            log = scenario_lifecycle(Path(temp) / 'scenario1.db', [])
        self.assertTrue(log)

    def test_scenario_2_replay_restart_and_concurrent_publish(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'scenario2.db'
            scenario_replay_restart(path, [])
            scenario_concurrent(Path(temp) / 'concurrent.db', [])

    def test_scenario_3_chain_views_and_memory_bound(self):
        with TemporaryDirectory() as temp:
            _log, peak_delta = scenario_chain_views(
                Path(temp) / 'chain.db', [])
        self.assertLess(peak_delta, 1024 * 1024)


class EdgeAndPersistenceTests(unittest.TestCase):
    def test_json_and_framing_errors(self):
        with TemporaryDirectory() as temp:
            with serve(Path(temp) / 'edge.db') as port:
                status, _h, data = call_http(port, 'POST', '/releases',
                                        raw=b'{not json')
                self.assertEqual((status, json.loads(data)),
                                 (400, {'error': 'invalid_request'}))

                status, _h, data = call_http(port, 'POST', '/releases',
                                        obj={'id': 'bad id!', 'changes': []})
                self.assertEqual(status, 400)
                self.assertEqual(json.loads(data)['error'], 'invalid_request')

                status, _h, data = call_http(port, 'POST', '/releases',
                                        obj={'id': 'r1', 'changes': []})
                self.assertEqual(status, 400)

                changes = [{'key': f'k{i}', 'if_match': None,
                            'body': b64(b'x'), 'requires': []}
                           for i in range(33)]
                status, _h, data = call_http(port, 'POST', '/releases',
                                        obj={'id': 'r1', 'changes': changes})
                self.assertEqual(status, 400)

                dup = {'id': 'r1', 'changes': [
                    {'key': 'k', 'if_match': None, 'body': b64(b'x')},
                    {'key': 'k', 'if_match': None, 'body': b64(b'y')}]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=dup)
                self.assertEqual(status, 400)

                bad_b64 = {'id': 'r1', 'changes': [
                    {'key': 'k', 'if_match': None, 'body': 'not base64!!'}]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=bad_b64)
                self.assertEqual((status, json.loads(data)),
                                 (400, {'error': 'invalid_request'}))

                too_big_body = b64(b'x' * 65537)
                oversized_doc = {'id': 'r1', 'changes': [
                    {'key': 'k', 'if_match': None, 'body': too_big_body}]}
                status, _h, data = call_http(port, 'POST', '/releases',
                                        obj=oversized_doc)
                self.assertEqual((status, json.loads(data)),
                                 (413, {'error': 'body_too_large'}))

                status, _h, data = call_http(
                    port, 'POST', '/releases', raw=b'x' * (3 * 1024 * 1024 + 1))
                self.assertEqual((status, json.loads(data)),
                                 (413, {'error': 'body_too_large'}))

                status, _h, data = call_http(port, 'POST', '/views',
                                        raw=b'{bad')
                self.assertEqual((status, json.loads(data)),
                                 (400, {'error': 'invalid_request'}))
                status, _h, data = call_http(port, 'POST', '/views',
                                        obj={'roots': []})
                self.assertEqual(status, 400)
                status, _h, data = call_http(port, 'POST', '/views',
                                        obj={'roots': ['missing']})
                self.assertEqual((status, json.loads(data)),
                                 (404, {'error': 'root_not_found'}))
                status, _h, data = call_http(
                    port, 'POST', '/views', raw=b'{"roots":[]}' + b' ' * 8192)
                self.assertEqual((status, json.loads(data)),
                                 (413, {'error': 'body_too_large'}))

    def test_view_closure_order_tie_break_and_too_many_entries(self):
        with TemporaryDirectory() as temp:
            with serve(Path(temp) / 'views.db') as port:
                # root depends on aaa and bbb; both are leaf keys.
                obj = {'id': 'roll-order', 'changes': [
                    {'key': 'aaa', 'if_match': None, 'body': b64(b'a'),
                     'requires': []},
                    {'key': 'bbb', 'if_match': None, 'body': b64(b'b'),
                     'requires': []},
                    {'key': 'root', 'if_match': None, 'body': b64(b'r'),
                     'requires': [{'key': 'bbb', 'from_release': True},
                                 {'key': 'aaa', 'from_release': True}]},
                ]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=obj)
                self.assertEqual(status, 201, data)
                status, _h, data = call_http(port, 'POST', '/views',
                                        obj={'roots': ['root']})
                self.assertEqual(status, 201, data)
                entries = json.loads(data)['entries']
                self.assertEqual([e['key'] for e in entries],
                                 ['aaa', 'bbb', 'root'])

                # Build a 33-key chain across two releases.
                first = {'id': 'roll-chain33-a', 'changes': [
                    {'key': f'c{i:02d}', 'if_match': None,
                     'body': b64(b'x'),
                     'requires': ([{'key': f'c{i - 1:02d}',
                                    'from_release': True}] if i else [])}
                    for i in range(32)]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=first)
                self.assertEqual(status, 201, data[:200])
                second = {'id': 'roll-chain33-b', 'changes': [
                    {'key': 'c32', 'if_match': None, 'body': b64(b'y'),
                     'requires': [{'key': 'c31', 'etag': '"1"'}]}]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=second)
                self.assertEqual(status, 201, data)
                status, _h, data = call_http(port, 'POST', '/views',
                                        obj={'roots': ['c32']})
                self.assertEqual((status, json.loads(data)['error']),
                                 (413, 'view_too_large'))

    def test_failed_release_id_can_be_reused_and_quota_is_256(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'quota.db'
            catalog = Catalog(db_path)

            def commit(rid, key, match=None, body=b'x', requires=None):
                obj = {'id': rid, 'changes': [
                    {'key': key, 'if_match': match,
                     'body': b64(body),
                     'requires': requires or []}]}
                raw = json.dumps(obj, separators=(',', ':')).encode()
                parsed_id, changes = parse_release(raw)
                return catalog.commit_release(parsed_id, raw, changes)

            # A precondition failure does not occupy the release id.
            from conditional_origin import PreconditionFailed
            with self.assertRaises(PreconditionFailed):
                commit('roll-reuse', 'k1', match='"9"')
            status, receipt = commit('roll-reuse', 'k1')
            self.assertEqual(status, 201)
            self.assertIn(b'roll-reuse', receipt)

            for i in range(255):  # plus roll-reuse = 256 successful ids
                status, _r = commit(f'quota-{i:03d}', f'q{i:04d}')
                self.assertEqual(status, 201)
            with self.assertRaises(ReleaseLimit):
                commit('quota-overflow', 'q-over')
            # Replaying an existing id still works at the quota.
            status, replay = commit('roll-reuse', 'k1')
            self.assertEqual(status, 201)

    def test_legacy_database_reopens_and_keeps_working(self):
        import sqlite3
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'legacy.db'
            raw_conn = sqlite3.connect(db_path)
            raw_conn.execute(
                'CREATE TABLE documents (key TEXT PRIMARY KEY, '
                'generation INTEGER NOT NULL, body BLOB NOT NULL)')
            raw_conn.execute(
                "INSERT INTO documents VALUES ('oldkey', 7, ?)",
                (b'legacy-bytes-\x00\x01',))
            raw_conn.commit()
            raw_conn.close()

            catalog = Catalog(db_path)
            row = catalog.get('oldkey')
            self.assertEqual(row, (7, b'legacy-bytes-\x00\x01'))

            with serve(db_path) as port:
                status, headers, data = call_http(port, 'GET', '/config/oldkey')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"7"', b'legacy-bytes-\x00\x01'))
                status, _h, data = call_http(
                    port, 'PUT', '/config/oldkey', raw=b'updated',
                    headers={'If-Match': '"7"'})
                self.assertEqual(status, 200, data)
                status, headers, data = call_http(port, 'GET', '/config/oldkey')
                self.assertEqual((headers['etag'], data), ('"8"', b'updated'))


class ReleaseSemanticsTests(unittest.TestCase):
    def test_dependency_precedence_bytes_id_boundary_and_concurrent_replay(self):
        with TemporaryDirectory() as temp:
            with serve(Path(temp) / 'sem.db') as port:
                status, _h, _d = call_http(
                    port, 'PUT', '/config/core', raw=b'core-v1',
                    headers={'If-None-Match': '*'})
                self.assertEqual(status, 201)
                status, _h, _d = call_http(
                    port, 'PUT', '/config/relay', raw=b'relay-v1',
                    headers={'If-None-Match': '*'})
                self.assertEqual(status, 201)

                link = {'id': 'roll-link', 'changes': [
                    {'key': 'relay', 'if_match': '"1"', 'body': b64(b'relay-v1'),
                     'requires': [{'key': 'core', 'etag': '"1"'}]}]}
                status, _h, data = call_http(port, 'POST', '/releases', obj=link)
                self.assertEqual(status, 201, data)
                self.assertEqual(json.loads(data)['changes'],
                                 [{'key': 'relay', 'etag': '"2"'}])

                # Replacing core without refreshing relay's pin is a conflict
                # and leaves every member untouched.
                update_core = {'id': 'roll-core-update', 'changes': [
                    {'key': 'core', 'if_match': '"1"', 'body': b64(b'core-v2'),
                     'requires': []}]}
                status, _h, data = call_http(
                    port, 'POST', '/releases', obj=update_core)
                self.assertEqual((status, json.loads(data)),
                                 (409, {'error': 'dependency_conflict'}))
                status, headers, data = call_http(port, 'GET', '/config/core')
                self.assertEqual((headers['etag'], data), ('"1"', b'core-v1'))
                status, headers, data = call_http(port, 'GET', '/config/relay')
                self.assertEqual((headers['etag'], data), ('"2"', b'relay-v1'))

                # Removing a still-referenced upstream is rejected.
                remove_core = {'id': 'roll-remove-core', 'changes': [
                    {'key': 'core', 'if_match': '"1"', 'remove': True}]}
                status, _h, data = call_http(
                    port, 'POST', '/releases', obj=remove_core)
                self.assertEqual((status, json.loads(data)),
                                 (409, {'error': 'dependency_conflict'}))
                status, headers, _d = call_http(port, 'GET', '/config/core')
                self.assertEqual(headers['etag'], '"1"')

                # from_release without a same-release upsert target conflicts.
                bad_from = {'id': 'roll-bad-from', 'changes': [
                    {'key': 'relay', 'if_match': '"2"', 'body': b64(b'relay-v1'),
                     'requires': [{'key': 'ghost', 'from_release': True}]}]}
                status, _h, data = call_http(
                    port, 'POST', '/releases', obj=bad_from)
                self.assertEqual((status, json.loads(data)),
                                 (409, {'error': 'dependency_conflict'}))

                # from_release pointing at a change that removes the target.
                from_remove = {'id': 'roll-from-remove', 'changes': [
                    {'key': 'core', 'if_match': '"1"', 'remove': True},
                    {'key': 'relay', 'if_match': '"2"', 'body': b64(b'relay-v1'),
                     'requires': [{'key': 'core', 'from_release': True}]},
                ]}
                status, _h, data = call_http(
                    port, 'POST', '/releases', obj=from_remove)
                self.assertEqual((status, json.loads(data)),
                                 (409, {'error': 'dependency_conflict'}))
                status, headers, _d = call_http(port, 'GET', '/config/core')
                self.assertEqual(headers['etag'], '"1"')
                status, headers, _d = call_http(port, 'GET', '/config/relay')
                self.assertEqual(headers['etag'], '"2"')

                # Empty body and embedded NUL bytes survive Base64 round-trip.
                bytes_release = {'id': 'roll-bytes', 'changes': [
                    {'key': 'empty', 'if_match': None, 'body': '', 'requires': []},
                    {'key': 'nul', 'if_match': None,
                     'body': b64(b'\x00\x01\x00\xff'), 'requires': []}]}
                status, _h, data = call_http(
                    port, 'POST', '/releases', obj=bytes_release)
                self.assertEqual(status, 201, data)
                status, headers, data = call_http(port, 'GET', '/config/empty')
                self.assertEqual((status, headers['etag'], data),
                                 (200, '"1"', b''))
                status, _h, data = call_http(port, 'GET', '/config/nul')
                self.assertEqual(data, b'\x00\x01\x00\xff')

                # Release id length boundary.
                long_id = 'a' * 64
                status, _h, data = call_http(port, 'POST', '/releases', obj={
                    'id': long_id,
                    'changes': [{'key': 'k64', 'if_match': None,
                                 'body': b64(b'x'), 'requires': []}]})
                self.assertEqual(status, 201, data)
                status, _h, data = call_http(port, 'POST', '/releases', obj={
                    'id': 'a' * 65,
                    'changes': [{'key': 'k65', 'if_match': None,
                                 'body': b64(b'x'), 'requires': []}]})
                self.assertEqual((status, json.loads(data)),
                                 (400, {'error': 'invalid_request'}))

                # Two concurrent identical requests with the same id and bytes
                # both replay the same receipt; the key advances only once.
                same_obj = {'id': 'roll-same-id', 'changes': [
                    {'key': 'shared', 'if_match': None,
                     'body': b64(b'shared-body'), 'requires': []}]}
                same_raw = json.dumps(same_obj, separators=(',', ':')).encode()
                barrier = Barrier(2, timeout=10)
                replies = {}

                def post_same(name):
                    barrier.wait()
                    replies[name] = call_http(
                        port, 'POST', '/releases', raw=same_raw)

                with ThreadPoolExecutor(max_workers=2) as pool:
                    list(pool.map(post_same, ('one', 'two')))
                self.assertEqual([r[0] for r in replies.values()], [201, 201])
                self.assertEqual(replies['one'][2], replies['two'][2])
                status, headers, data = call_http(port, 'GET', '/config/shared')
                self.assertEqual((headers['etag'], data),
                                 ('"1"', b'shared-body'))


if __name__ == '__main__':
    unittest.main(verbosity=2)
