import http.client
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Thread

from conditional_origin import Catalog, handler


@contextmanager
def serve(path):
    with ThreadingHTTPServer(('127.0.0.1', 0), handler(Catalog(path))) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.02})
        worker.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            worker.join()


def request(port, method, body=None, headers=None, path='/config/relay'):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        return response.status, response.getheader('ETag'), response.read()
    finally:
        conn.close()


def exercise(path):
    with serve(path) as port, ThreadPoolExecutor(max_workers=2) as editors:
        assert request(port, 'PUT', b'original', {'If-None-Match': '*'})[:2] == (201, '"1"')
        arrived = Barrier(2, timeout=3)

        def edit(body):
            before = request(port, 'GET')
            arrived.wait()
            reply = request(port, 'PUT', body, {'If-Match': before[1]})
            return body, reply

        results = dict(editors.map(edit, (b'editor one', b'editor two')))
        final = request(port, 'GET')
    return results, final


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        results, final = exercise(Path(temp) / 'config.db')
        assert sorted(reply[0] for reply in results.values()) == [200, 412]
        assert final == (200, '"2"', next(body for body, reply in results.items() if reply[0] == 200))
        print('created=201 concurrent_put=200,412 final_etag="2" bytes=winning_edit')
