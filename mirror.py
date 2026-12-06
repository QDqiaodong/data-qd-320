"""Compare trusted read-only HTTP replicas without routing users to the candidate.

Release mode (``Mirror(primary, None, slots=..., state_dir=...)``) adds a
staged candidate, durable comparison evidence and synchronous promotion while
keeping the original shadow construction and result strings intact.
"""
import contextlib
import fcntl
import json
import os
import tempfile
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from threading import BoundedSemaphore, Event, Lock, RLock
from urllib.parse import urlsplit


LIMIT = 65536
MAX_REVISION = 1 << 63
MIN_RELEASE_SLOTS = 2
MAX_RELEASE_SLOTS = 32
MAX_PATHS = 16
MAX_PATH_LEN = 1024
STATE_NAME = 'mirror-state.json'
LOCK_NAME = 'mirror.lock'


@dataclass(frozen=True)
class Reply:
    status: int
    body: bytes


@dataclass(frozen=True)
class ObservedRead:
    response: Reply
    observation: Future


class _Lease:
    """A candidate connection that a promotion check may revoke."""

    __slots__ = ('revision', 'conn', 'preempted', 'finished', 'settle_lock')

    def __init__(self, revision):
        self.revision = revision
        self.conn = None
        self.preempted = False
        self.finished = Event()
        # Serializes revocation against result settlement so a flag check
        # can never observe a closed-but-unmarked connection.
        self.settle_lock = Lock()

    def attach(self, connection):
        self.conn = connection

    def preempt(self):
        with self.settle_lock:
            self.preempted = True
            connection = self.conn
            if connection is not None:
                # Shut the raw socket down in both directions so a blocked
                # send or recv unblocks; close() alone may leave a buffered
                # request still in flight.
                socket = getattr(connection, 'sock', None)
                if socket is not None:
                    with contextlib.suppress(OSError):
                        socket.shutdown(2)
                with contextlib.suppress(OSError):
                    connection.close()

    def settle(self):
        # Holds the same lock preempt() needs, so a concurrent revocation
        # completes (flag + close) before the result is chosen.
        with self.settle_lock:
            return self.preempted


def _compare_replies(primary, candidate):
    if candidate.status != primary.status:
        return 'status differs'
    if candidate.body != primary.body:
        return 'body differs'
    return 'match'


class Mirror:
    def __init__(self, primary, candidate, *, slots=1, state_dir=None):
        if type(slots) is not int or slots < 1:
            raise ValueError('expected positive candidate capacity')
        self._release = state_dir is not None
        if self._release:
            if candidate is not None:
                raise ValueError('release mode requires candidate=None')
            if not (MIN_RELEASE_SLOTS <= slots <= MAX_RELEASE_SLOTS):
                raise ValueError(
                    'release mode slots must be between %d and %d'
                    % (MIN_RELEASE_SLOTS, MAX_RELEASE_SLOTS))
            self._state_dir = os.path.abspath(state_dir)
            os.makedirs(self._state_dir, exist_ok=True)
            self._lock_fh = open(os.path.join(self._state_dir, LOCK_NAME), 'a+')
            try:
                fcntl.flock(self._lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self._lock_fh.close()
                raise OSError('state dir is already in use by another Mirror')
            self._state_path = os.path.join(self._state_dir, STATE_NAME)
            self._state = self._load_state(primary)
            self._promo_lock = Lock()
            self._state_lock = RLock()
            self._lease_lock = Lock()
            self._leases = {}
            self._lease_seq = 0
            # Count of candidate HTTP connections currently open; the
            # semaphore bounds this to slots, across rounds and promotion
            # checks alike.
            self._conn_lock = Lock()
            self._live_connections = 0
            self._peak_connections = 0
        else:
            self.primary, self.candidate = primary, candidate
        self._slots = BoundedSemaphore(slots)
        self._workers = ThreadPoolExecutor(max_workers=slots)

    @property
    def live_candidate_connections(self):
        with self._conn_lock:
            return self._live_connections

    @property
    def peak_candidate_connections(self):
        with self._conn_lock:
            return self._peak_connections

    def _connection_opened(self):
        with self._conn_lock:
            self._live_connections += 1
            if self._live_connections > self._peak_connections:
                self._peak_connections = self._live_connections

    def _connection_closed(self):
        with self._conn_lock:
            self._live_connections -= 1

    # ------------------------------------------------------------------ state

    def _load_state(self, primary):
        if not os.path.exists(self._state_path):
            state = {
                'version': 1,
                'primary': list(primary),
                'candidate': None,
                'last_revision': 0,
                'rounds': {},
                'poisoned': False,
            }
            self._persist_state(state)
            return state
        with open(self._state_path, 'r', encoding='utf-8') as handle:
            state = json.load(handle)
        state['primary'] = tuple(state['primary'])
        state.setdefault('rounds', {})
        state.setdefault('poisoned', False)
        state.setdefault('last_revision', 0)
        if state['candidate'] is not None:
            state['candidate']['endpoint'] = tuple(
                state['candidate']['endpoint'])
            state['candidate']['paths'] = list(state['candidate']['paths'])
        return state

    def _persist_state(self, state):
        """Atomically write state; callers hold the state lock in release mode."""
        fd, tmp = tempfile.mkstemp(dir=self._state_dir, prefix='.state-',
                                   suffix='.tmp')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                json.dump(state, handle, separators=(',', ':'))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self._state_path)
            dir_fd = os.open(self._state_dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise

    def _persist(self):
        self._persist_state(self._state)

    # ------------------------------------------------------------- validation

    @staticmethod
    def _valid_path(path):
        parsed = urlsplit(path)
        return (path.startswith('/') and not path.startswith('//')
                and not parsed.scheme and not parsed.netloc
                and not parsed.fragment
                and all(33 <= ord(char) <= 126 for char in path))

    @classmethod
    def _check_path(cls, path):
        if not isinstance(path, str) or not cls._valid_path(path):
            raise ValueError('expected an absolute ASCII path and optional query')

    @staticmethod
    def _check_endpoint(endpoint):
        if (not isinstance(endpoint, tuple) or len(endpoint) != 2
                or not isinstance(endpoint[0], str) or not endpoint[0]
                or type(endpoint[1]) is not int
                or not (0 <= endpoint[1] <= 65535)):
            raise ValueError('expected an (host, port) endpoint tuple')

    def _check_stage_args(self, revision, endpoint, paths):
        if type(revision) is not int or not (0 < revision < MAX_REVISION):
            raise ValueError('revision must be a positive 63-bit integer')
        self._check_endpoint(endpoint)
        if not isinstance(paths, (list, tuple)) or not (
                1 <= len(paths) <= MAX_PATHS):
            raise ValueError('paths must contain 1 to %d request paths'
                             % MAX_PATHS)
        if any(not isinstance(path, str) for path in paths):
            raise ValueError('paths must be strings')
        if len(set(paths)) != len(paths):
            raise ValueError('paths must be distinct')
        for path in paths:
            if len(path) > MAX_PATH_LEN or not self._valid_path(path):
                raise ValueError(
                    'expected an absolute ASCII path and optional query')

    # ---------------------------------------------------------------- fetching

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

    def _fetch_leased(self, endpoint, path, lease):
        connection = HTTPConnection(*endpoint, timeout=2)
        # A preempt() closes this socket; forbid silent reconnect so the
        # interrupted request fails instead of opening an untracked socket.
        original_connect = connection.connect
        state = {'connected': False}

        def connect_once():
            if state['connected']:
                raise OSError('shadow revoked before request was sent')
            state['connected'] = True
            original_connect()

        connection.connect = connect_once
        self._connection_opened()
        lease.attach(connection)
        try:
            connection.request('GET', path)
            with connection.getresponse() as response:
                body = response.read(LIMIT + 1)
                if len(body) > LIMIT or response.length not in (None, 0):
                    raise OSError('response is too large or incomplete')
                return Reply(response.status, body)
        finally:
            connection.close()
            self._connection_closed()

    def _fetch_candidate_counted(self, endpoint, path):
        """Candidate GET for promotion checks; counts toward the slot cap."""
        connection = HTTPConnection(*endpoint, timeout=2)
        self._connection_opened()
        try:
            connection.request('GET', path)
            with connection.getresponse() as response:
                body = response.read(LIMIT + 1)
                if len(body) > LIMIT or response.length not in (None, 0):
                    raise OSError('response is too large or incomplete')
                return Reply(response.status, body)
        finally:
            connection.close()
            self._connection_closed()

    def _compare(self, path, primary):
        try:
            candidate = self._fetch(self.candidate, path)
        except (OSError, HTTPException):
            return 'candidate unavailable'
        return _compare_replies(primary, candidate)

    # ------------------------------------------------------------- normal get

    def _get_shadow(self, path, primary):
        if not self._slots.acquire(blocking=False):
            observation = Future()
            observation.set_result('skipped: capacity')
            return observation
        try:
            observation = self._workers.submit(self._compare, path, primary)
        except BaseException:
            self._slots.release()
            raise
        observation.add_done_callback(lambda _: self._slots.release())
        return observation

    # ------------------------------------------------------------ release get

    def _register_lease(self, lease):
        with self._lease_lock:
            self._lease_seq += 1
            self._leases[self._lease_seq] = lease
            return self._lease_seq

    def _select_victim(self, current_revision):
        # Prefer shadows from rounds that are no longer current.
        fallback = None
        for lease in self._leases.values():
            if lease.revision != current_revision:
                return lease
            if fallback is None:
                fallback = lease
        return fallback

    def _acquire_check_slot(self, current_revision):
        while not self._slots.acquire(blocking=False):
            with self._lease_lock:
                victim = self._select_victim(current_revision)
            if victim is None:  # pragma: no cover - slots imply leases
                Event().wait(0.01)
                continue
            victim.preempt()
            # Wait until the revoked shadow actually releases its slot.
            # The HTTP read itself fails promptly once the socket is closed;
            # a bounded wait here could race the worker's cleanup and let the
            # check oversubscribe the candidate connection limit.
            victim.finished.wait()

    def _record_evidence(self, lease, revision, path, result):
        """Persist one conclusion. Returns the settled future result."""
        with self._state_lock:
            if lease.settle():
                return 'skipped: preempted'
            candidate = self._state['candidate']
            record = self._state['rounds'].get(str(revision))
            if (candidate is None or candidate['revision'] != revision
                    or record is None or path not in candidate['paths']):
                return result  # round replaced: settle without touching state
            if path in record:
                return record[path]  # first conclusion is permanent
            record[path] = result
            try:
                self._persist()
            except OSError:
                record.pop(path, None)
                self._state['poisoned'] = True
                return 'evidence unavailable'
            return result

    def _shadow_work(self, future, revision, endpoint, path, primary_reply,
                     registered):
        lease = _Lease(revision)
        token = self._register_lease(lease)
        try:
            try:
                candidate = self._fetch_leased(endpoint, path, lease)
            except (OSError, HTTPException):
                # settle() blocks a concurrent preempt() mid-close, so the
                # result always reflects a revocation that was underway.
                future.set_result('skipped: preempted' if lease.settle()
                                  else 'candidate unavailable')
                return
            if lease.settle():
                future.set_result('skipped: preempted')
                return
            result = _compare_replies(primary_reply, candidate)
            if registered:
                result = self._record_evidence(lease, revision, path, result)
            if lease.settle():
                future.set_result('skipped: preempted')
            else:
                future.set_result(result)
        except BaseException as exc:  # pragma: no cover - defensive
            if not future.done():
                future.set_exception(exc)
        finally:
            with self._lease_lock:
                self._leases.pop(token, None)
            self._slots.release()
            lease.finished.set()

    def _get_release(self, path):
        with self._state_lock:
            primary_endpoint = self._state['primary']
            candidate = self._state['candidate']
        primary_reply = self._fetch(primary_endpoint, path)
        future = Future()
        if candidate is None:
            future.set_result('skipped: no candidate')
            return ObservedRead(primary_reply, future)
        revision = candidate['revision']
        endpoint = candidate['endpoint']
        registered = path in candidate['paths']
        if registered:
            with self._state_lock:
                record = self._state['rounds'].get(str(revision), {})
                if path in record:
                    # One retained conclusion per registered path per round.
                    future.set_result('skipped: capacity')
                    return ObservedRead(primary_reply, future)
        if not self._slots.acquire(blocking=False):
            future.set_result('skipped: capacity')
            return ObservedRead(primary_reply, future)
        try:
            self._workers.submit(self._shadow_work, future, revision,
                                 endpoint, path, primary_reply, registered)
        except BaseException:
            self._slots.release()
            raise
        return ObservedRead(primary_reply, future)

    def get(self, path):
        self._check_path(path)
        if not self._release:
            primary = self._fetch(self.primary, path)
            return ObservedRead(primary, self._get_shadow(path, primary))
        return self._get_release(path)

    # ---------------------------------------------------------------- staging

    def stage(self, revision, endpoint, paths):
        if not self._release:
            raise ValueError('stage requires release mode')
        self._check_stage_args(revision, endpoint, paths)
        with self._state_lock:
            if revision <= self._state['last_revision']:
                raise ValueError('revision must be strictly increasing')
            candidate = {
                'revision': revision,
                'endpoint': tuple(endpoint),
                'paths': list(paths),
            }
            previous = self._state['candidate']
            previous_rounds = self._state['rounds']
            previous_last = self._state['last_revision']
            previous_poison = self._state['poisoned']
            self._state['candidate'] = candidate
            self._state['last_revision'] = revision
            self._state['rounds'] = {str(revision): {}}
            self._state['poisoned'] = False
            try:
                self._persist()
            except OSError:
                self._state['candidate'] = previous
                self._state['rounds'] = previous_rounds
                self._state['last_revision'] = previous_last
                self._state['poisoned'] = previous_poison
                raise
        # In-flight shadows of the replaced round keep using their snapshotted
        # endpoint and become no-ops against the new evidence on completion.

    # -------------------------------------------------------------- promotion

    def _promotion_view(self):
        """Snapshot under the state lock; returns None when poisoned."""
        if self._state['poisoned']:
            return None
        candidate = self._state['candidate']
        if candidate is None:
            return False
        record = self._state['rounds'].get(str(candidate['revision']), {})
        return candidate, record

    def _promote(self, revision):
        while True:
            with self._state_lock:
                view = self._promotion_view()
                if view is None:
                    return 'incomplete'
                if view is False:
                    return 'stale'
                candidate, record = view
                if candidate['revision'] != revision:
                    return 'stale'
                if any(result != 'match' for result in record.values()):
                    return 'mismatch'
                missing = [path for path in candidate['paths']
                           if path not in record]
                primary_endpoint = self._state['primary']
                candidate_endpoint = candidate['endpoint']
            if not missing:
                break
            path = missing[0]
            try:
                primary_reply = self._fetch(primary_endpoint, path)
            except (OSError, HTTPException):
                return 'incomplete'
            self._acquire_check_slot(revision)
            try:
                with self._state_lock:
                    view = self._promotion_view()
                    if view is None:
                        return 'incomplete'
                    if view is False or view[0]['revision'] != revision:
                        return 'stale'
                    if any(result != 'match'
                           for result in view[1].values()):
                        return 'mismatch'
                    candidate_endpoint = view[0]['endpoint']
                try:
                    candidate_reply = self._fetch_candidate_counted(
                        candidate_endpoint, path)
                except (OSError, HTTPException):
                    return 'incomplete'
            finally:
                self._slots.release()
            result = _compare_replies(primary_reply, candidate_reply)
            with self._state_lock:
                view = self._promotion_view()
                if view is None:
                    return 'incomplete'
                if view is False or view[0]['revision'] != revision:
                    return 'stale'
                candidate, record = view
                if path not in candidate['paths']:
                    return 'stale'
                if path in record:
                    if record[path] != 'match':
                        return 'mismatch'
                else:
                    record[path] = result
                    try:
                        self._persist()
                    except OSError:
                        record.pop(path, None)
                        self._state['poisoned'] = True
                        return 'incomplete'
                    if result != 'match':
                        return 'mismatch'
        with self._state_lock:
            view = self._promotion_view()
            if view is None:
                return 'incomplete'
            if view is False or view[0]['revision'] != revision:
                return 'stale'
            candidate, record = view
            if any(result != 'match' for result in record.values()):
                return 'mismatch'
            if any(path not in record or record[path] != 'match'
                   for path in candidate['paths']):
                return 'incomplete'
            new_primary = candidate['endpoint']
            previous_primary = self._state['primary']
            previous_candidate = self._state['candidate']
            previous_rounds = self._state['rounds']
            self._state['primary'] = new_primary
            self._state['candidate'] = None
            self._state['rounds'] = {}
            try:
                self._persist()
            except OSError:
                self._state['primary'] = previous_primary
                self._state['candidate'] = previous_candidate
                self._state['rounds'] = previous_rounds
                self._state['poisoned'] = True
                return 'incomplete'
        return 'promoted'

    def promote(self, revision):
        if not self._release:
            raise ValueError('promote requires release mode')
        if type(revision) is not int:
            raise ValueError('revision must be an integer')
        if not self._promo_lock.acquire(blocking=False):
            return 'busy'
        try:
            return self._promote(revision)
        finally:
            self._promo_lock.release()

    def close(self):
        self._workers.shutdown(wait=True)
        if self._release:
            with contextlib.suppress(OSError):
                fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
            self._lock_fh.close()
