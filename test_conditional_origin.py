import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise, request, serve


class OriginTests(unittest.TestCase):
    def test_only_one_real_client_can_update_the_same_generation(self):
        with TemporaryDirectory() as temp:
            results, final = exercise(Path(temp) / 'config.db')
            self.assertEqual(sorted(reply[0] for reply in results.values()), [200, 412])
            self.assertEqual({reply[1] for reply in results.values()}, {'"2"'})
            winner = next(body for body, reply in results.items() if reply[0] == 200)
            self.assertEqual(final, (200, '"2"', winner))

    def test_missing_or_wrong_preconditions_do_not_change_persisted_bytes(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'config.db'
            with serve(path) as port:
                self.assertEqual(request(port, 'PUT', b'no condition')[0], 428)
                self.assertEqual(request(port, 'PUT', b'absent', {'If-Match': '"1"'})[0], 412)
                self.assertEqual(request(port, 'PUT', b'good', {'If-None-Match': '*'})[0], 201)
                self.assertEqual(request(port, 'PUT', b'weak', {'If-Match': 'W/"1"'})[0], 400)
                self.assertEqual(request(port, 'PUT', b'overwritten', {'If-None-Match': '*'})[0], 412)
                self.assertEqual(request(port, 'PUT', b'x' * 65537, {'If-Match': '"1"'})[0], 413)
            with serve(path) as port:
                self.assertEqual(request(port, 'GET'), (200, '"1"', b'good'))
