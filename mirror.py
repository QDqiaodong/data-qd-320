"""Compare trusted read-only HTTP replicas without routing users to the candidate."""
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from threading import BoundedSemaphore
from urllib.parse import urlsplit


LIMIT = 65536


@dataclass(frozen=True)
class Reply:
    status: int
    body: bytes


@dataclass(frozen=True)
class ObservedRead:
    response: Reply
    observation: Future


class Mirror:
    def __init__(self, primary, candidate, *, slots=1):
        if type(slots) is not int or slots < 1:
            raise ValueError('expected positive candidate capacity')
        self.primary, self.candidate = primary, candidate
        self._slots = BoundedSemaphore(slots)
        self._workers = ThreadPoolExecutor(max_workers=slots)

    @staticmethod
    def _fetch(endpoint, path):
        connection = HTTPConnection(*endpoint, timeout=2)
        try:
            connection.request('GET', path)
            with connection.getresponse() as response:
                body = response.read(LIMIT + 1)
                if len(body) > LIMIT or response.length not in (None, 0):
                    raise OSError('response is too large or incomplete')
                return Reply(response.status, body)
        finally:
            connection.close()

    def _compare(self, path, primary):
        try:
            candidate = self._fetch(self.candidate, path)
        except (OSError, HTTPException):
            return 'candidate unavailable'
        if candidate.status != primary.status:
            return 'status differs'
        if candidate.body != primary.body:
            return 'body differs'
        return 'match'

    def get(self, path):
        parsed = urlsplit(path)
        if (not path.startswith('/') or path.startswith('//') or parsed.scheme
                or parsed.netloc or parsed.fragment or any(ord(c) < 33 or ord(c) > 126 for c in path)):
            raise ValueError('expected an absolute ASCII path and optional query')
        primary = self._fetch(self.primary, path)
        if not self._slots.acquire(blocking=False):
            observation = Future()
            observation.set_result('skipped: capacity')
        else:
            try:
                observation = self._workers.submit(self._compare, path, primary)
            except BaseException:
                self._slots.release()
                raise
            observation.add_done_callback(lambda _: self._slots.release())
        return ObservedRead(primary, observation)

    def close(self):
        self._workers.shutdown(wait=True)
