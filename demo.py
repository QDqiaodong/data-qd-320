from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from mirror import Mirror, Reply


@contextmanager
def serve(respond):
    class Fixture(BaseHTTPRequestHandler):
        def do_GET(self):
            status, body = respond(self.path)
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Fixture) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def exercise():
    started, unblock = Event(), Event()

    def candidate(path):
        started.set()
        if not unblock.wait(2):
            return 503, b'timed out'
        return 200, b'candidate'

    with serve(lambda _: (200, b'primary')) as main, serve(candidate) as shadow:
        mirror = Mirror(main, shadow)
        try:
            initial = mirror.get('/status')
            assert started.wait(1) and not initial.observation.done()
            rejected = mirror.get('/status')
            assert rejected.response == Reply(200, b'primary')
            assert rejected.observation.result() == 'skipped: capacity'
        finally:
            unblock.set()
            mirror.close()
    return initial.response, initial.observation.result()


if __name__ == '__main__':
    assert exercise() == (Reply(200, b'primary'), 'body differs')
    print('served=primary candidate=body_differs saturated_shadow=skipped')
