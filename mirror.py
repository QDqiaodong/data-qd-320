"""Compare trusted read-only HTTP replicas without routing users to the candidate.

Release mode (``Mirror(primary, None, slots=..., state_dir=...)``) adds a
staged candidate, durable comparison evidence and synchronous promotion while
keeping the original shadow construction and result strings intact.

Artifact mode (``artifact_replicas=(r1, r2, r3)``) adds large artifact
delivery via :meth:`Mirror.get_artifact`.  A round is bound to the approved
primary revision and the full request path; when the primary cannot serve a
complete, compliant response the three configured read-only replicas vote and
two matching complete responses deliver the artifact.
"""
import contextlib
import fcntl
import hashlib
import json
import os
import re
import shutil
import socket
import tempfile
import time
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import _base
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from threading import (BoundedSemaphore, Condition, Event, Lock, RLock, Thread,
                     current_thread as threading_current_thread)
from urllib.parse import urlsplit


LIMIT = 65536
MAX_REVISION = 1 << 63
MIN_RELEASE_SLOTS = 2
MAX_RELEASE_SLOTS = 32
MAX_PATHS = 16
MAX_PATH_LEN = 1024
STATE_NAME = 'mirror-state.json'
LOCK_NAME = 'mirror.lock'
SOCKET_TIMEOUT = 2
ARTIFACT_MAX_BODY = 8 * 1024 * 1024
ARTIFACT_MEMORY_BUDGET = 256 * 1024
ARTIFACT_STAGING_BUDGET = 16 * 1024 * 1024
ARTIFACT_CHUNK = 64 * 1024
ARTIFACT_REPLICA_COUNT = 3
_DIGEST_RE = re.compile(r'[0-9a-f]{64}')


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


# ----------------------------------------------------------- artifact support


class _ArtifactFuture(Future):
    """Standard future whose cancellation is visible to the round coordinator.

    A waiter may only be cancelled while it is still waiting for a selected
    source body; once per-caller delivery work starts the call settles with
    its delivery outcome.
    """

    __slots__ = ('_waiter',)

    def __init__(self, waiter):
        super().__init__()
        self._waiter = waiter

    def cancel(self):
        waiter = self._waiter
        with self._condition:
            # Cancellation is only valid while still waiting for the source.
            if (self._state != _base.PENDING or waiter.done
                    or waiter.cancelled or waiter.delivering):
                return False
            waiter.cancelled = True
            self._state = _base.CANCELLED
            self._condition.notify_all()
        self._invoke_callbacks()
        # A cancelled call may be the round's last waiter; if so the round
        # must stop its in-flight reads and clean up its source spools.
        waiter.on_cancel()
        return True


class _ArtifactWaiter:
    """One get_artifact call, with its own digest, target and cancellation."""

    __slots__ = ('target', 'digest', 'future', 'cancelled', 'delivering',
                 'done', 'round')

    def __init__(self, target, digest):
        self.target = target
        self.digest = digest
        self.future = _ArtifactFuture(self)
        self.cancelled = False
        # Set under the future lock when per-caller delivery begins; from that
        # instant on the call must settle with its delivery outcome.
        self.delivering = False
        self.done = False
        self.round = None  # attached by the round when the waiter registers

    def on_cancel(self):
        # Hand off to the round so it can stop reads once no waiter remains.
        if self.round is not None:
            self.round.cancel_waiter(self)


class _ArtifactProtocolError(Exception):
    """A response that is not a complete, compliant artifact response."""


class _ArtifactSource:
    """One GET from one endpoint for one round.

    A source issues exactly one GET, never reconnects and never re-reads.
    Bytes are spooled to a temp file; memory is only ever held chunk-wise.
    """

    __slots__ = ('endpoint', 'role', 'spool', 'spool_path', 'spool_len',
                 'holds_permit', 'digest', 'state', 'error',
                 'thread', 'sock', 'last_progress')

    PENDING = 'pending'
    RUNNING = 'running'
    COMPLETE = 'complete'
    FAILED = 'failed'

    def __init__(self, endpoint, role, staging_dir):
        self.endpoint = endpoint
        self.role = role  # 'primary' or a replica index
        fd, self.spool_path = tempfile.mkstemp(
            dir=staging_dir, prefix='.spool-', suffix='.part')
        self.spool = os.fdopen(fd, 'wb')
        self.spool_len = 0       # actual logical bytes held in the spool
        self.holds_permit = False
        self.digest = None
        self.state = self.PENDING
        self.error = None
        self.thread = None
        self.sock = None
        self.last_progress = time.monotonic()

    def close_spool(self):
        if self.spool is not None:
            with contextlib.suppress(OSError):
                self.spool.close()
            self.spool = None

    def remove_spool(self):
        self.close_spool()
        if self.spool_path is not None:
            with contextlib.suppress(OSError):
                os.unlink(self.spool_path)
            self.spool_path = None

    def shutdown(self):
        # Interrupt a blocked recv so the single in-flight GET terminates.
        if self.sock is not None:
            with contextlib.suppress(OSError):
                self.sock.shutdown(socket.SHUT_RDWR)


class _ArtifactRound:
    """One shared source-reading round keyed by primary revision and path.

    Concurrent :meth:`Mirror.get_artifact` calls for the same approved primary
    revision and full request path share a single source read.  Each caller
    keeps its own digest, target and cancellation.
    """

    def __init__(self, mirror, revision, path, primary_endpoint):
        self._mirror = mirror
        self.revision = revision
        self.path = path
        self.primary_endpoint = primary_endpoint
        # Reentrant: the coordinator holds this lock while inspecting a round
        # and the selection helper re-enters it to publish the decision.
        self.lock = RLock()
        self.cond = Condition(self.lock)
        self.waiters = []
        self.sources = []
        self.phase = 'primary'        # 'primary', 'replicas', 'finished'
        self.outcome = None           # terminal reason shared by waiters
        self.selected_spool = None    # path of the body chosen for delivery
        self.selected_source = None
        self.selected_digest = None
        self.finished = False
        self.cleaned = False
        self.done_event = Event()
        # Per-round budgets; the process-wide counters are peak observation.
        self.mem_held = 0
        self.disk_actual = 0
        # At most two sources spool a body at the same time.  With 8 MiB
        # bodies this caps source staging at 16 MiB and guarantees at least
        # two sources can always read a full body (no three-way livelock).
        # All three replicas still issue their single GET immediately; a
        # source without a permit leaves its bytes in kernel socket buffers,
        # which are outside the source budget.
        self.spool_permits = 2
        self.coordinator = Thread(
            target=self._coordinate, name='artifact-coordinator', daemon=True)

    # ------------------------------------------------------------- accounting

    def _account_memory(self, delta):
        with self.lock:
            new_held = self.mem_held + delta
            # Kernel buffers are outside this budget; four concurrent sources
            # each hold at most one 64 KiB chunk, so 256 KiB is the ceiling.
            if delta > 0 and new_held > ARTIFACT_MEMORY_BUDGET:
                raise RuntimeError('artifact memory budget exceeded')
            self.mem_held = new_held
            self._mirror.memory_held += delta
            if self._mirror.memory_held > self._mirror.peak_memory:
                self._mirror.peak_memory = self._mirror.memory_held

    def _charge_spool(self, size):
        """Record actual logical spool bytes after a chunk is written."""
        with self.lock:
            self.disk_actual += size
            self._mirror.staging_held += size
            if self._mirror.staging_held > self._mirror.peak_staging:
                self._mirror.peak_staging = self._mirror.staging_held

    def _acquire_spool_permit(self, source):
        """Gate body spooling so at most two sources stage at once.

        Every replica has already sent its single GET before reaching here;
        a blocked source parks without reading its socket, so the bytes stay
        in kernel buffers and a stalled peer can neither block the leaders
        nor trigger a second request to any endpoint.
        """
        with self.lock:
            while self.spool_permits <= 0:
                if self.phase == 'finished' or \
                        source.state != _ArtifactSource.RUNNING:
                    return False
                self.cond.wait(timeout=0.05)
            self.spool_permits -= 1
            return True

    def _release_spool_permit(self):
        with self.lock:
            self.spool_permits += 1
            self.cond.notify_all()

    # ------------------------------------------------------------- source I/O

    def _open_connection(self, endpoint):
        connection = HTTPConnection(*endpoint, timeout=SOCKET_TIMEOUT)
        # Never silently reconnect: one GET per source per round, no second
        # read on a dropped socket.
        original_connect = connection.connect
        state = {'connected': False}

        def connect_once():
            if state['connected']:
                raise OSError('artifact source reconnect is not allowed')
            state['connected'] = True
            original_connect()

        connection.connect = connect_once
        return connection

    def _read_source(self, source):
        # Single-ownership rule: only this reader thread creates, charges and
        # removes the source's working spool.  The coordinator waits for the
        # thread to end before it reclaims non-selected spools, so file removal
        # can never race an in-flight write.
        completed = False
        try:
            with self.lock:
                source.state = _ArtifactSource.RUNNING
            connection = self._open_connection(source.endpoint)
            try:
                connection.request('GET', self.path)
                source.sock = connection.sock
                response = connection.getresponse()
                status = response.status
                length = response.length
                # A 200 must carry an explicit, usable Content-Length and must
                # not exceed 8 MiB; anything else is not a votable response.
                if (status != 200 or not isinstance(length, int) or length <= 0
                        or length > ARTIFACT_MAX_BODY):
                    if status != 200:
                        # Preserve the real HTTP status for primary routing.
                        source.error = status
                    raise _ArtifactProtocolError()
                # At most two sources hold a spool permit at once, so two full
                # 8 MiB bodies (16 MiB) can always be staged; a source without
                # a permit leaves its bytes in kernel socket buffers, which are
                # outside the source budget.
                if not self._acquire_spool_permit(source):
                    return
                source.holds_permit = True
                hasher = hashlib.sha256()
                received = 0
                try:
                    while received < length:
                        with self.lock:
                            if self.phase == 'finished':
                                raise _ArtifactProtocolError()
                        self._account_memory(ARTIFACT_CHUNK)
                        try:
                            chunk = response.read(
                                min(ARTIFACT_CHUNK, length - received))
                        finally:
                            self._account_memory(-ARTIFACT_CHUNK)
                        if not chunk:
                            raise _ArtifactProtocolError()
                        if source.spool is None:
                            raise _ArtifactProtocolError()
                        source.spool.write(chunk)
                        hasher.update(chunk)
                        received += len(chunk)
                        with self.lock:
                            source.spool_len = received
                            source.last_progress = time.monotonic()
                        self._charge_spool(len(chunk))
                    if received != length:
                        raise _ArtifactProtocolError()
                finally:
                    # The permit frees as soon as draining stops; a complete
                    # body's bytes stay charged on disk until this same thread
                    # finalizes the spool below, but its slot opens at once.
                    if source.holds_permit:
                        source.holds_permit = False
                        self._release_spool_permit()
            finally:
                with contextlib.suppress(OSError):
                    connection.close()
                source.sock = None
            source.close_spool()
            with self.lock:
                source.state = _ArtifactSource.COMPLETE
                source.digest = hasher.hexdigest()
                source.spool_len = received
                self.cond.notify_all()
            completed = True
        except _ArtifactProtocolError:
            with self.lock:
                source.state = _ArtifactSource.FAILED
                if source.error is None:
                    source.error = 'protocol'
                self.cond.notify_all()
        except (OSError, HTTPException) as exc:
            with self.lock:
                source.state = _ArtifactSource.FAILED
                source.error = exc
                self.cond.notify_all()
        except BaseException:  # pragma: no cover - defensive
            with self.lock:
                source.state = _ArtifactSource.FAILED
                source.error = 'unexpected error'
                self.cond.notify_all()
            raise
        finally:
            self._finalize_source(source, completed)

    def _finalize_source(self, source, completed):
        """Exclusive teardown of a source's working spool and its accounting.

        Only this reader thread ever removes its own spool file, so the
        coordinator can never delete a file a reader is still writing.  Once a
        source finishes, its body leaves the source-staging budget (its vote
        metadata is already recorded); the single selected source's file is
        retained on disk for delivery while every other file is removed.
        """
        with self.lock:
            retain_file = completed and (
                self.selected_source is None
                or source is self.selected_source)
            held = source.spool_len
            if held:
                # A finished body no longer counts toward the 16 MiB source
                # budget regardless of whether its file is retained.
                source.spool_len = 0
                self.disk_actual -= held
                self._mirror.staging_held -= held
            if not retain_file:
                source.remove_spool()
            self.cond.notify_all()

    def _start_source(self, endpoint, role):
        source = _ArtifactSource(
            endpoint, role, self._mirror._staging_dir_ensure())
        thread = Thread(target=self._read_source, args=(source,),
                        name='artifact-source', daemon=True)
        source.thread = thread
        with self.lock:
            self.sources.append(source)
        thread.start()
        return source

    # ----------------------------------------------------------- coordinator

    def _coordinate(self):
        selected = False
        try:
            primary = self._start_source(
                self.primary_endpoint, 'primary')
            self._wait_terminal(primary)
            if not self._has_waiters():
                self._abandon()
                return
            if primary.state == _ArtifactSource.COMPLETE:
                self._select_and_deliver(primary)
                selected = True
                return
            # Only transport interruption, read timeout, truncation, an
            # invalid/oversized length or HTTP 5xx permit replica fallback;
            # any other primary HTTP status is reported as an http error.
            if isinstance(primary.error, int) and not (
                    500 <= primary.error <= 599):
                self._terminate('http error')
                return
            with self.lock:
                self.phase = 'replicas'
                self.cond.notify_all()
            replicas = [
                self._start_source(endpoint, index)
                for index, endpoint
                in enumerate(self._mirror.artifact_replicas)]
            while True:
                with self.lock:
                    if not self._active_waiters_locked():
                        self._abandon_locked()
                        return
                    if self.phase == 'finished':
                        return
                    chosen = self._quorum_locked(replicas)
                    if chosen is not None:
                        self._select_and_deliver(chosen)
                        selected = True
                        return
                    if all(s.state in (_ArtifactSource.COMPLETE,
                                       _ArtifactSource.FAILED)
                           for s in replicas):
                        self._terminate('unavailable')
                        return
                    self.cond.wait(timeout=0.05)
        except BaseException:  # pragma: no cover - defensive
            self._terminate('unavailable')
        finally:
            # Selection leaves delivery in progress; every other ending must
            # reclaim the round here so it detaches from the mirror registry
            # and a later call for the same key opens a fresh round.
            if not selected and not self.cleaned:
                self._cleanup()

    def _terminate(self, outcome):
        """Settle all waiters with a non-delivery outcome, then clean up."""
        with self.lock:
            self._finish_round_locked(outcome)
        self._cleanup()

    def _select_and_deliver(self, chosen):
        """Commit a chosen complete source, then settle every source thread.

        Marking the round finished stops non-selected readers from growing
        their spools; their own finalize step deletes those files.  We join
        all reader threads before touching any spool, so file removal can
        never race an in-flight write.
        """
        with self.lock:
            self.selected_source = chosen
            self.selected_spool = chosen.spool_path
            self.selected_digest = chosen.digest
            self.phase = 'finished'
            self.outcome = 'selected'
            self.finished = True
            sources = list(self.sources)
            waiters = list(self.waiters)
            self.cond.notify_all()
        # Stop sources that are still draining; the chosen one has already
        # completed so its socket is closed.
        for source in sources:
            if source is not chosen and source.state == \
                    _ArtifactSource.RUNNING:
                source.shutdown()
        current = threading_current_thread()
        for source in sources:
            if (source.thread is not None and source.thread.is_alive()
                    and source.thread is not current):
                source.thread.join(timeout=SOCKET_TIMEOUT + 1)
        with self.lock:
            # All reader threads have ended, so touching their spools here can
            # never race a write.  Reclaim every non-selected complete spool
            # that was retained while the vote was open; failed and stopped
            # readers already removed their own, and every finished body has
            # already been dropped from the byte budget in _finalize_source.
            for source in sources:
                if source is not chosen and source.spool_path is not None:
                    source.remove_spool()
            spool_path = self.selected_spool
            digest = self.selected_digest
        for waiter in waiters:
            if not waiter.cancelled and not waiter.done:
                Thread(target=self._deliver,
                       args=(waiter, spool_path, digest),
                       name='artifact-deliver', daemon=True).start()

    def _has_waiters(self):
        with self.lock:
            return self._active_waiters_locked()

    def _active_waiters_locked(self):
        return any(not w.cancelled and not w.done for w in self.waiters)

    def _wait_terminal(self, source):
        with self.lock:
            while source.state not in (_ArtifactSource.COMPLETE,
                                       _ArtifactSource.FAILED):
                if self.phase == 'finished':
                    return
                self.cond.wait(timeout=0.05)

    def _quorum_locked(self, replicas):
        groups = {}
        for source in replicas:
            if source.state != _ArtifactSource.COMPLETE:
                continue
            key = (source.spool_len, source.digest)
            voters = groups.setdefault(key, [])
            voters.append(source)
            if len(voters) == 2:
                # Two compliant complete responses with matching length and
                # digest deliver immediately; the third peer may still block.
                return voters[0]
        return None

    def _deliver(self, waiter, spool_path, digest):
        tmp_path = None
        # Atomically leave the cancellable waiting state.  A cancel() that wins
        # the future lock first settles the future as CANCELLED; otherwise this
        # delivery owns the call and any later cancel() returns False.
        with waiter.future._condition:
            if waiter.future._state != _base.PENDING or waiter.cancelled:
                self._settle_cancelled_locked(waiter)
                return
            waiter.delivering = True
        try:
            if waiter.digest != digest:
                waiter.done = True
                waiter.future.set_result('digest mismatch')
                return
            target_dir = os.path.dirname(
                os.path.abspath(waiter.target)) or '.'
            try:
                fd, tmp_path = tempfile.mkstemp(
                    dir=target_dir, prefix='.artifact-', suffix='.tmp')
                with os.fdopen(fd, 'wb') as out, \
                        open(spool_path, 'rb') as src:
                    shutil.copyfileobj(src, out, ARTIFACT_CHUNK)
                    out.flush()
                    os.fsync(out.fileno())
                # Atomic replacement; any failure leaves the original target.
                os.replace(tmp_path, waiter.target)
                tmp_path = None
            except OSError:
                waiter.done = True
                waiter.future.set_result('write failed')
                return
            waiter.done = True
            waiter.future.set_result('delivered')
        except BaseException as exc:  # pragma: no cover - defensive
            waiter.done = True
            if not waiter.future.done():
                waiter.future.set_exception(exc)
        finally:
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    os.unlink(tmp_path)
            self._note_waiter_finished()

    def _settle_cancelled_locked(self, waiter):
        # Caller holds waiter.future._condition.
        if waiter.future._state == _base.PENDING:
            waiter.future._state = _base.CANCELLED
            waiter.future._condition.notify_all()
        waiter.done = True

    def _settle_cancelled(self, waiter):
        with waiter.future._condition:
            self._settle_cancelled_locked(waiter)
        waiter.future._invoke_callbacks()
        self._note_waiter_finished()

    def _note_waiter_finished(self):
        with self.lock:
            if self._active_waiters_locked():
                return
            # This round has no waiters left: terminate whatever is still in
            # flight and release the source staging for this round.
            if self.phase != 'finished':
                self._abandon_locked()
        self._cleanup()

    def cancel_waiter(self, waiter):
        # The future lock has already marked the waiter cancelled atomically;
        # here the round only reacts by stopping reads when it is the last one.
        with self.lock:
            self.cond.notify_all()
            still_active = self._active_waiters_locked()
        if not still_active:
            # The cancellation cannot undo reads other calls still rely on;
            # when none remain, in-flight reads stop and spools are cleaned.
            Thread(target=self._note_waiter_finished, daemon=True).start()

    def register(self, waiter):
        with self.lock:
            if self.cleaned:
                return False
            waiter.round = self
            self.waiters.append(waiter)
            self.cond.notify_all()
            return True

    def _finish_round_locked(self, outcome):
        self.phase = 'finished'
        self.outcome = outcome
        self.finished = True
        self.cond.notify_all()
        for waiter in list(self.waiters):
            if waiter.cancelled:
                Thread(target=self._settle_cancelled, args=(waiter,),
                       name='artifact-cancel', daemon=True).start()
            elif not waiter.done:
                waiter.done = True
                waiter.future.set_result(outcome)

    def _abandon(self):
        with self.lock:
            self._abandon_locked()
        self._cleanup()

    def _abandon_locked(self):
        # No active callers remain: terminate in-flight reads and release all
        # source resources without touching any caller target.
        if self.phase == 'finished':
            return
        self.phase = 'finished'
        self.finished = True
        self.outcome = 'abandoned'
        self.cond.notify_all()
        for source in self.sources:
            source.shutdown()

    def _cleanup(self):
        # Join source threads and remove every remaining spool file exactly
        # once, then detach the round from the mirror registry.
        with self.lock:
            if self.cleaned:
                return
            self.cleaned = True
            sources = list(self.sources)
            coordinator = self.coordinator
        current = threading_current_thread()
        for source in sources:
            if (source.thread is not None and source.thread.is_alive()
                    and source.thread is not current):
                source.thread.join(timeout=SOCKET_TIMEOUT + 1)
        for source in sources:
            if source.spool_path is not None:
                held = source.spool_len
                source.remove_spool()
                if held:
                    with self.lock:
                        self.disk_actual -= held
                        self._mirror.staging_held -= held
        if coordinator.is_alive() and coordinator is not current:
            coordinator.join(timeout=SOCKET_TIMEOUT + 1)
        self._mirror._drop_round(self.revision, self.path)
        self.done_event.set()


class Mirror:
    def __init__(self, primary, candidate, *, slots=1, state_dir=None,
                 artifact_replicas=None):
        if type(slots) is not int or slots < 1:
            raise ValueError('expected positive candidate capacity')
        # Validate the static endpoint configuration before acquiring any
        # resource, so a rejected construction leaves no lock file behind.
        self.artifact_replicas = self._check_artifact_replicas(
            artifact_replicas, primary, candidate)
        # Process-wide artifact accounting; each round additionally enforces
        # its own 256 KiB memory and 16 MiB spool budgets.
        self._artifact_lock = Lock()
        self._artifact_rounds = {}
        self._staging_dir = None
        self._staging_root = None
        self._closed = False
        self.memory_held = 0
        self.peak_memory = 0
        self.staging_held = 0
        self.peak_staging = 0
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

    @classmethod
    def _check_artifact_replicas(cls, artifact_replicas, primary, candidate):
        if artifact_replicas is None:
            return None
        if isinstance(artifact_replicas, str) or not isinstance(
                artifact_replicas, (tuple, list)):
            raise ValueError(
                'artifact_replicas must be a sequence of three endpoints')
        if len(artifact_replicas) != ARTIFACT_REPLICA_COUNT:
            raise ValueError(
                'artifact_replicas must contain exactly three endpoints')
        replicas = tuple(tuple(endpoint) for endpoint in artifact_replicas)
        for endpoint in replicas:
            cls._check_endpoint(endpoint)
        if len(set(replicas)) != ARTIFACT_REPLICA_COUNT:
            raise ValueError('artifact replicas must use distinct addresses')
        forbidden = {tuple(primary)}
        if candidate is not None:
            forbidden.add(tuple(candidate))
        if any(endpoint in forbidden for endpoint in replicas):
            raise ValueError(
                'artifact replicas must be separate from the primary and the '
                'release candidate')
        return replicas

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
                'primary_revision': 0,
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
        # State files written before artifact delivery have no primary
        # revision; the committed primary is treated as revision zero.
        state.setdefault('primary_revision', 0)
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

    # ------------------------------------------------------ artifact delivery

    @staticmethod
    def _check_digest(digest):
        if not isinstance(digest, str) or _DIGEST_RE.fullmatch(digest) is None:
            raise ValueError(
                'sha256 must be a 64-character lowercase hexadecimal string')

    @staticmethod
    def _check_target(target):
        if not isinstance(target, str) or not target or '\x00' in target:
            raise ValueError('target must be a local file path to replace')

    def _staging_dir_ensure(self):
        with self._artifact_lock:
            if self._closed:
                raise ValueError('mirror is closed')
            if self._staging_dir is None:
                root = tempfile.mkdtemp(prefix='mirror-artifacts-')
                self._staging_root = root
                self._staging_dir = root
            return self._staging_dir

    def _drop_round(self, revision, path):
        with self._artifact_lock:
            round_obj = self._artifact_rounds.get((revision, path))
            if round_obj is not None and round_obj.cleaned:
                self._artifact_rounds.pop((revision, path), None)

    def artifact_peaks(self):
        """Lifetime peaks as (source body memory peak, source spool peak)."""
        with self._artifact_lock:
            return self.peak_memory, self.peak_staging

    def get_artifact(self, path, target, *, sha256):
        if self.artifact_replicas is None:
            raise ValueError('artifact replicas are not configured')
        self._check_path(path)
        self._check_target(target)
        self._check_digest(sha256)
        waiter = _ArtifactWaiter(target, sha256)
        # The instance lock covers round lookup and waiter registration so a
        # round can never clean itself up between being found and being joined.
        while True:
            with self._artifact_lock:
                if self._closed:
                    raise ValueError('mirror is closed')
                if self._release:
                    with self._state_lock:
                        revision = self._state['primary_revision']
                        primary_endpoint = self._state['primary']
                else:
                    revision = 0
                    primary_endpoint = self.primary
                key = (revision, path)
                round_obj = self._artifact_rounds.get(key)
                if round_obj is None or round_obj.cleaned:
                    round_obj = _ArtifactRound(
                        self, revision, path, primary_endpoint)
                    self._artifact_rounds[key] = round_obj
                    round_obj.coordinator.start()
                if round_obj.register(waiter):
                    return waiter.future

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
            previous_revision = self._state['primary_revision']
            self._state['primary'] = new_primary
            # New calls after promotion bind a new artifact round even when
            # the promoted endpoint address equals the previous primary.
            self._state['primary_revision'] = revision
            self._state['candidate'] = None
            self._state['rounds'] = {}
            try:
                self._persist()
            except OSError:
                self._state['primary'] = previous_primary
                self._state['primary_revision'] = previous_revision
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
        # Stop accepting new artifact work; accepted rounds run to completion
        # (the 2 s source socket timeout bounds the wait) and then release
        # every source connection and spool file.
        with self._artifact_lock:
            self._closed = True
            rounds = list(self._artifact_rounds.values())
        for round_obj in rounds:
            round_obj.done_event.wait(timeout=SOCKET_TIMEOUT * 4 + 2)
            # A round whose sources stay wedged beyond the timeout is stopped
            # and reclaimed forcibly rather than leaking its resources.
            if not round_obj.done_event.is_set():
                with round_obj.lock:
                    round_obj._abandon_locked()
                round_obj._cleanup()
        if self._staging_root is not None:
            shutil.rmtree(self._staging_root, ignore_errors=True)
            self._staging_root = None
            self._staging_dir = None
        self._workers.shutdown(wait=True)
        if self._release:
            with contextlib.suppress(OSError):
                fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
            self._lock_fh.close()
