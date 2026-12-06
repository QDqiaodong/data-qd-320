"""Acceptance tests for Mirror.get_artifact large artifact delivery."""
import hashlib
import os
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import CancelledError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mirror import (ARTIFACT_MAX_BODY, ARTIFACT_MEMORY_BUDGET,
                    ARTIFACT_STAGING_BUDGET, Mirror)

SIZE = ARTIFACT_MAX_BODY
ARTIFACT = bytes((i * 31 + 7) % 256 for i in range(SIZE))
DIGEST = hashlib.sha256(ARTIFACT).hexdigest()
BAD_DIGEST = '00' * 32


def _wait_for(predicate, timeout=2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class ArtifactServer:
    """Loopback server with per-path behavior scripts and request counts."""

    def __init__(self, default='ok'):
        self._scripts = {}
        self._default = (default, ARTIFACT, None, None)
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.counts = {}
        self.active = 0
        self.peak = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with outer.cond:
                    outer.active += 1
                    outer.peak = max(outer.peak, outer.active)
                    outer.counts[self.path] = \
                        outer.counts.get(self.path, 0) + 1
                    outer.cond.notify_all()
                try:
                    script = outer._scripts.get(self.path, outer._default)
                    mode, body, event, tail = script
                    if mode == 'small':
                        payload = b'same:' + self.path.encode()
                        self.send_response(200)
                        self.send_header('Content-Length',
                                         str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                    elif mode == 'ok':
                        self.send_response(200)
                        self.send_header('Content-Length', str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    elif mode == 'cut':
                        self.send_response(200)
                        self.send_header('Content-Length', str(len(body)))
                        self.end_headers()
                        self.wfile.write(body[:len(body) // 2])
                        self.wfile.flush()
                        self.close_connection = True
                    elif mode == 'stall-tail':
                        # Send every byte but the last, then block until the
                        # test releases the event.
                        self.send_response(200)
                        self.send_header('Content-Length', str(len(body)))
                        self.end_headers()
                        self.wfile.write(body[:-1])
                        self.wfile.flush()
                        if event is not None:
                            event.wait(10)
                        self.wfile.write(body[-1:])
                    elif mode == 'status':
                        self.send_response(tail)
                        self.send_header('Content-Length', '0')
                        self.end_headers()
                    elif mode == 'oversize':
                        self.send_response(200)
                        self.send_header('Content-Length',
                                         str(len(body) + 1))
                        self.end_headers()
                        self.wfile.write(body)
                    elif mode == 'no-length':
                        self.send_response(200)
                        self.end_headers()
                        self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    with outer.cond:
                        outer.active -= 1
                        outer.cond.notify_all()

            def log_message(self, *a):
                pass

        self.httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={'poll_interval': 0.01}, daemon=True)

    @property
    def address(self):
        return self.httpd.server_address

    def set(self, path, mode='ok', body=ARTIFACT, event=None, tail=None):
        self._scripts[path] = (mode, body, event, tail)

    def reset(self, path, mode='ok', body=ARTIFACT):
        self._scripts[path] = (mode, body, None, None)

    def wait_active(self, count, timeout=3):
        with self.cond:
            deadline = time.time() + timeout
            while self.active < count and time.time() < deadline:
                self.cond.wait(max(0.0, deadline - time.time()))
            return self.active >= count

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.thread.join()
        self.httpd.server_close()


class ArtifactTests(unittest.TestCase):
    def setUp(self):
        self.workdir = tempfile.mkdtemp()
        self.targets = []
        self._counter = 0

    def tearDown(self):
        shutil.rmtree(self.workdir, ignore_errors=True)

    def target(self, name):
        path = os.path.join(self.workdir, name)
        self.targets.append(path)
        return path

    def mirror(self, primary, replicas):
        self._counter += 1
        return Mirror(
            primary.address, None, slots=2,
            state_dir=os.path.join(self.workdir, 'state-%d' % self._counter),
            artifact_replicas=tuple(r.address for r in replicas))

    # ------------------------------------------------------------ validation

    def test_constructor_validates_replica_configuration(self):
        ep = ('127.0.0.1', 8000)
        good = [('127.0.0.1', p) for p in (8001, 8002, 8003)]
        # Unconfigured replicas reject get_artifact with ValueError.
        m = Mirror(ep, None, slots=2,
                   state_dir=os.path.join(self.workdir, 's0'))
        try:
            with self.assertRaises(ValueError):
                m.get_artifact('/x', self.target('t'), sha256=DIGEST)
        finally:
            m.close()
        for bad in (
            [('127.0.0.1', 1)],                       # too few
            good + [('127.0.0.1', 8004)],             # too many
            [('127.0.0.1', 1), ('127.0.0.1', 2)],     # too few (2)
            [('host', '80'), ('host', 2), ('host', 3)],  # non-int port
            [('', 1), ('host', 2), ('host', 3)],      # empty host
            [good[0], good[0], good[1]],              # duplicate address
            [ep, good[0], good[1]],                   # equals primary
        ):
            with self.assertRaises(ValueError):
                Mirror(ep, None, slots=2,
                       state_dir=os.path.join(self.workdir, 'sb'),
                       artifact_replicas=tuple(bad))
        # Replicas must not equal the candidate in shadow mode.
        with self.assertRaises(ValueError):
            Mirror(ep, good[0],
                   artifact_replicas=(good[0], good[1], good[2]))
        # A valid tuple of three distinct endpoints is accepted.
        m = Mirror(ep, None, slots=2,
                   state_dir=os.path.join(self.workdir, 'sok'),
                   artifact_replicas=tuple(good))
        m.close()

    def test_get_artifact_validates_arguments(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                for bad_path in ('relative', '//x', '/x#f', '/x y', 7):
                    with self.assertRaises(ValueError):
                        mirror.get_artifact(
                            bad_path, self.target('t'), sha256=DIGEST)
                for bad_digest in ('', 'A' * 64, '0' * 63, 'g' * 64,
                                   DIGEST[:-1] + ' ', 123):
                    with self.assertRaises(ValueError):
                        mirror.get_artifact('/x', self.target('t'),
                                            sha256=bad_digest)
                for bad_target in ('', None, 7):
                    with self.assertRaises(ValueError):
                        mirror.get_artifact('/x', bad_target, sha256=DIGEST)
            finally:
                mirror.close()

    # --------------------------------------------------------- primary paths

    def test_primary_complete_delivers_without_replica_traffic(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                target = self.target('a')
                future = mirror.get_artifact('/pkg?r=1', target,
                                             sha256=DIGEST)
                self.assertEqual(future.result(5), 'delivered')
                with open(target, 'rb') as handle:
                    self.assertEqual(
                        hashlib.sha256(handle.read()).hexdigest(), DIGEST)
                self.assertEqual(primary.counts['/pkg?r=1'], 1)
                self.assertEqual(r1.counts, {})
                self.assertEqual(r2.counts, {})
                self.assertEqual(r3.counts, {})
                mem_peak, disk_peak = mirror.artifact_peaks()
                self.assertLessEqual(mem_peak, ARTIFACT_MEMORY_BUDGET)
                self.assertEqual(mem_peak, 65536)
                self.assertLessEqual(disk_peak, ARTIFACT_STAGING_BUDGET)
                self.assertEqual(disk_peak, SIZE)
            finally:
                mirror.close()

    def test_primary_404_is_http_error_and_never_touches_replicas(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set('/missing', mode='status', tail=404)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    '/missing', self.target('m'), sha256=DIGEST)
                self.assertEqual(future.result(5), 'http error')
                self.assertEqual(r1.counts, {})
                self.assertEqual(r2.counts, {})
                self.assertEqual(r3.counts, {})
                self.assertFalse(os.path.exists(self.targets[-1]))
            finally:
                mirror.close()

    def test_primary_403_is_http_error(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set('/denied', mode='status', tail=403)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    '/denied', self.target('d'), sha256=DIGEST)
                self.assertEqual(future.result(5), 'http error')
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                mirror.close()

    def test_primary_5xx_triggers_replica_fallback(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set('/p', mode='status', tail=503)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    '/p', self.target('p'), sha256=DIGEST)
                self.assertEqual(future.result(5), 'delivered')
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts['/p'], 1)
            finally:
                mirror.close()

    def test_primary_invalid_length_and_oversize_fall_back(self):
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set('/no-len', mode='no-length')
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    '/no-len', self.target('n'), sha256=DIGEST)
                self.assertEqual(future.result(5), 'delivered')
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts['/no-len'], 1)
            finally:
                mirror.close()

    def test_primary_oversize_content_length_falls_back(self):
        path = '/too-big'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='oversize')
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    path, self.target('big'), sha256=DIGEST)
                # An invalid/oversized length is a recoverable primary fault,
                # not an http error: the replicas deliver the body instead.
                self.assertEqual(future.result(8), 'delivered')
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts[path], 1)
            finally:
                mirror.close()

    # ------------------------------------------------------------- failover 1

    def test_quorum_completes_while_third_replica_blocks_at_last_byte(self):
        path = '/big?rev=1'
        release_stall = threading.Event()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='cut')
            r3.set(path, mode='stall-tail', event=release_stall)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    path, self.target('q'), sha256=DIGEST)
                # All three replicas issue their single GET up front.
                self.assertTrue(r1.wait_active(1))
                self.assertTrue(r2.wait_active(1))
                # The two unblocked replicas deliver without waiting on r3,
                # which is still holding back its final byte.
                self.assertEqual(future.result(8), 'delivered')
                target = self.targets[-1]
                with open(target, 'rb') as handle:
                    self.assertEqual(
                        hashlib.sha256(handle.read()).hexdigest(), DIGEST)
                # Exactly one GET per source for this round.
                self.assertEqual(primary.counts[path], 1)
                self.assertEqual(r1.counts[path], 1)
                self.assertEqual(r2.counts[path], 1)
                self.assertEqual(r3.counts[path], 1)
                mem_peak, disk_peak = mirror.artifact_peaks()
                self.assertLessEqual(mem_peak, ARTIFACT_MEMORY_BUDGET)
                self.assertLessEqual(disk_peak, ARTIFACT_STAGING_BUDGET)
            finally:
                release_stall.set()
                mirror.close()
            # The stalled replica's single GET still counts once.
            self.assertEqual(r3.counts[path], 1)

    def test_rotating_stalled_replica_still_delivers_each_round(self):
        # Round A: r3 stalls at the last byte. After promotion the new round
        # has r2 stalled instead; the healthy peers still deliver.
        path = '/big?rev=2'
        stall_a = threading.Event()
        stall_b = threading.Event()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3, \
                ArtifactServer() as candidate:
            primary.set(path, mode='cut')
            r3.set(path, mode='stall-tail', event=stall_a)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                fut_a = mirror.get_artifact(
                    path, self.target('a'), sha256=DIGEST)
                self.assertEqual(fut_a.result(8), 'delivered')
                self.assertEqual(r1.counts[path], 1)
                self.assertEqual(r2.counts[path], 1)
            finally:
                stall_a.set()
            # Promote a candidate from a small path so the primary revision
            # advances to a new endpoint.
            primary.set('/small', mode='small')
            candidate.set('/small', mode='small')
            mirror.stage(9, candidate.address, ['/small'])
            self.assertEqual(
                mirror.get('/small').observation.result(5), 'match')
            self.assertEqual(mirror.promote(9), 'promoted')
            # The new primary fails the artifact path, forcing a fresh
            # replica round where r2 now holds the last byte back.
            candidate.set(path, mode='cut')
            r2.set(path, mode='stall-tail', event=stall_b)
            try:
                fut_b = mirror.get_artifact(
                    path, self.target('b'), sha256=DIGEST)
                self.assertEqual(fut_b.result(8), 'delivered')
                self.assertEqual(candidate.counts[path], 1)
                # Fresh replica round: every replica is read again once.
                self.assertEqual(r1.counts[path], 2)
                self.assertEqual(r3.counts[path], 2)
                self.assertEqual(r2.counts[path], 2)
            finally:
                stall_b.set()
                mirror.close()

    def test_two_matching_replicas_beat_a_different_third(self):
        path = '/big?rev=3'
        different = bytearray(ARTIFACT)
        different[-1] ^= 0xFF
        different = bytes(different)
        diff_digest = hashlib.sha256(different).hexdigest()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='cut')
            r3.set(path, mode='ok', body=different)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    path, self.target('v'), sha256=DIGEST)
                self.assertEqual(future.result(8), 'delivered')
                self.assertNotEqual(diff_digest, DIGEST)
                with open(self.targets[-1], 'rb') as handle:
                    self.assertEqual(
                        hashlib.sha256(handle.read()).hexdigest(), DIGEST)
            finally:
                mirror.close()

    def test_no_quorum_returns_unavailable_and_releases_resources(self):
        path = '/big?rev=4'
        alt = bytearray(ARTIFACT)
        alt[0] ^= 1
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='cut')
            r1.set(path, mode='ok', body=bytes(alt))
            r2.set(path, mode='cut')
            r3.set(path, mode='cut')
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                future = mirror.get_artifact(
                    path, self.target('u'), sha256=DIGEST)
                self.assertEqual(future.result(8), 'unavailable')
                _, disk_peak = mirror.artifact_peaks()
                self.assertLessEqual(disk_peak, ARTIFACT_STAGING_BUDGET)
            finally:
                mirror.close()
            # The staging root and every spool file inside it are reclaimed.
            self.assertIsNone(mirror._staging_root)

    def test_failed_round_is_detached_so_a_later_call_opens_a_new_round(self):
        # Regression: a round that settles without a selected body must still
        # clean itself up, otherwise the next call for the same key joins a
        # dead coordinator and its future never completes.
        path = '/retry'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='status', tail=404)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                first = mirror.get_artifact(
                    path, self.target('r1'), sha256=DIGEST)
                self.assertEqual(first.result(8), 'http error')
                # The dead round detaches from the registry once its
                # coordinator finishes cleanup (just after the result is set).
                self.assertTrue(_wait_for(
                    lambda: mirror._artifact_rounds == {}, timeout=2))
                # A second call for the same key starts fresh and also settles
                # promptly rather than hanging on the abandoned coordinator.
                second = mirror.get_artifact(
                    path, self.target('r2'), sha256=DIGEST)
                self.assertEqual(second.result(8), 'http error')
                self.assertEqual(primary.counts[path], 2)
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                mirror.close()

    # -------------------------------------------------- concurrent callers

    def test_same_round_shares_one_source_read_per_endpoint(self):
        path = '/shared?x=1'
        gate = threading.Event()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='cut')
            for replica in (r1, r2, r3):
                replica.set(path, mode='stall-tail', event=gate)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                t_ok = self.target('ok')
                t_bad = self.target('bad')
                t_cancel = self.target('cancel')
                f_ok = mirror.get_artifact(path, t_ok, sha256=DIGEST)
                f_bad = mirror.get_artifact(path, t_bad, sha256=BAD_DIGEST)
                f_cancel = mirror.get_artifact(
                    path, t_cancel, sha256=DIGEST)
                self.assertTrue(r1.wait_active(1))
                # Cancel while the sources are still in flight.
                self.assertTrue(f_cancel.cancel())
                self.assertTrue(f_cancel.cancelled())
                gate.set()
                self.assertEqual(f_ok.result(8), 'delivered')
                self.assertEqual(f_bad.result(8), 'digest mismatch')
                # One GET per source despite three callers.
                self.assertEqual(primary.counts[path], 1)
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts[path], 1)
                with open(t_ok, 'rb') as handle:
                    self.assertEqual(
                        hashlib.sha256(handle.read()).hexdigest(), DIGEST)
                # The mismatch and cancelled calls keep their old targets.
                self.assertFalse(os.path.exists(t_bad))
                self.assertFalse(os.path.exists(t_cancel))
                # A late cancel cannot undo an already delivered call.
                self.assertFalse(f_ok.cancel())
            finally:
                gate.set()
                mirror.close()

    def test_cancel_and_delivery_race_never_corrupts_outcome(self):
        # Hammer cancellation against the delivery boundary: a future that
        # reports delivered must hold the full artifact, and a cancelled future
        # must never have replaced its target.
        path = '/race'
        for _ in range(20):
            with ArtifactServer() as primary, \
                    ArtifactServer() as r1, ArtifactServer() as r2, \
                    ArtifactServer() as r3:
                mirror = self.mirror(primary, (r1, r2, r3))
                try:
                    target = self.target('race-%d' % _)
                    future = mirror.get_artifact(
                        path + '?n=%d' % _, target, sha256=DIGEST)
                    # Race a cancel with completion; whichever wins is valid.
                    cancelled = future.cancel()
                    if cancelled:
                        with self.assertRaises(CancelledError):
                            future.result(8)
                        self.assertTrue(future.cancelled())
                        self.assertFalse(os.path.exists(target))
                    else:
                        self.assertEqual(future.result(8), 'delivered')
                        with open(target, 'rb') as handle:
                            self.assertEqual(
                                hashlib.sha256(handle.read()).hexdigest(),
                                DIGEST)
                finally:
                    mirror.close()

    def test_cancel_of_only_waiter_stops_inflight_read_and_cleans_spool(self):
        path = '/cancellable'
        release = threading.Event()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='stall-tail', event=release)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                target = self.target('c')
                future = mirror.get_artifact(path, target, sha256=DIGEST)
                self.assertTrue(primary.wait_active(1))
                self.assertTrue(future.cancel())
                self.assertTrue(future.cancelled())
                self.assertFalse(os.path.exists(target))
                # Replicas were never contacted: the primary was still active.
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                release.set()
                mirror.close()

    def test_existing_targets_are_preserved_on_failure_and_cancel(self):
        path = '/preserve'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='cut')
            r1.set(path, mode='cut')
            r2.set(path, mode='cut')
            r3.set(path, mode='cut')
            mirror = self.mirror(primary, (r1, r2, r3))
            old = b'original-content'
            t_unavail = self.target('u')
            t_bad = self.target('b')
            t_cancel = self.target('c')
            for path_target in (t_unavail, t_bad, t_cancel):
                with open(path_target, 'wb') as handle:
                    handle.write(old)
            f_unavail = mirror.get_artifact(
                path, t_unavail, sha256=DIGEST)
            f_bad = mirror.get_artifact(path, t_bad, sha256=BAD_DIGEST)
            f_cancel = mirror.get_artifact(path, t_cancel, sha256=DIGEST)
            f_cancel.cancel()
            self.assertEqual(f_unavail.result(8), 'unavailable')
            self.assertEqual(f_bad.result(8), 'unavailable')
            self.assertTrue(f_cancel.cancelled())
            for path_target in (t_unavail, t_bad, t_cancel):
                with open(path_target, 'rb') as handle:
                    self.assertEqual(handle.read(), old)
            mirror.close()

    # --------------------------------------------------- promotion isolation

    def test_promotion_binds_new_round_while_old_call_keeps_old_version(self):
        artifact_path = '/art?channel=stable'
        small_path = '/health'
        old_primary_release = threading.Event()
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3, \
                ArtifactServer() as candidate:
            # Old primary stalls the artifact path; small paths still answer.
            primary.set(artifact_path, mode='stall-tail',
                        event=old_primary_release)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                old_target = self.target('old')
                old_future = mirror.get_artifact(
                    artifact_path, old_target, sha256=DIGEST)
                self.assertTrue(primary.wait_active(1))

                # Promote from a small response path on another route.
                primary.set(small_path, mode='small')
                candidate.set(small_path, mode='small')
                mirror.stage(5, candidate.address, [small_path])
                self.assertEqual(
                    mirror.get(small_path).observation.result(5), 'match')
                self.assertEqual(mirror.promote(5), 'promoted')

                # New calls bind the new primary revision. The candidate
                # server serves artifacts fine; its address differs.
                new_target = self.target('new')
                new_future = mirror.get_artifact(
                    artifact_path, new_target, sha256=DIGEST)
                self.assertEqual(new_future.result(8), 'delivered')
                self.assertEqual(candidate.counts[artifact_path], 1)
                # The old primary's stalled read was never retried.
                self.assertEqual(primary.counts[artifact_path], 1)

                # Releasing the old call still delivers the original body.
                old_primary_release.set()
                self.assertEqual(old_future.result(8), 'delivered')
                with open(old_target, 'rb') as handle:
                    self.assertEqual(
                        hashlib.sha256(handle.read()).hexdigest(), DIGEST)
                self.assertEqual(primary.counts[artifact_path], 1)
            finally:
                old_primary_release.set()
                mirror.close()

    def test_promotion_same_address_still_opens_new_round(self):
        # Even when two approvals use the identical primary address, the new
        # revision must start fresh source reads.
        path = '/same-address'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3, \
                ArtifactServer() as candidate:
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                first = mirror.get_artifact(
                    path, self.target('one'), sha256=DIGEST)
                self.assertEqual(first.result(8), 'delivered')
                # Promote a candidate from a small path.
                mirror.stage(11, primary.address, ['/z'])
                primary.set('/z', mode='small')
                self.assertEqual(
                    mirror.get('/z').observation.result(5), 'match')
                self.assertEqual(mirror.promote(11), 'promoted')
                second = mirror.get_artifact(
                    path, self.target('two'), sha256=DIGEST)
                self.assertEqual(second.result(8), 'delivered')
                self.assertEqual(primary.counts[path], 2)
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                mirror.close()

    # ------------------------------------------------------------ write path

    def test_primary_revision_survives_reopen_and_binds_new_round(self):
        # The approved primary revision is durable: a reopened instance keeps
        # it and a subsequent promotion still opens a fresh artifact round.
        path = '/durable'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3, \
                ArtifactServer() as candidate:
            self._counter += 1
            state_dir = os.path.join(
                self.workdir, 'state-%d' % self._counter)
            replicas = (r1.address, r2.address, r3.address)
            mirror = Mirror(primary.address, None, slots=2,
                            state_dir=state_dir,
                            artifact_replicas=replicas)
            try:
                primary.set('/small', mode='small')
                candidate.set('/small', mode='small')
                mirror.stage(3, candidate.address, ['/small'])
                self.assertEqual(
                    mirror.get('/small').observation.result(5), 'match')
                self.assertEqual(mirror.promote(3), 'promoted')
                self.assertEqual(mirror._state['primary_revision'], 3)
            finally:
                mirror.close()

            mirror = Mirror(primary.address, None, slots=2,
                            state_dir=state_dir,
                            artifact_replicas=replicas)
            try:
                self.assertEqual(mirror._state['primary_revision'], 3)
                # Promoting again (another distinct revision) must start a new
                # artifact round even though the path is unchanged.
                primary.set('/small2', mode='small')
                candidate.set('/small2', mode='small')
                mirror.stage(4, candidate.address, ['/small2'])
                self.assertEqual(
                    mirror.get('/small2').observation.result(5), 'match')
                self.assertEqual(mirror.promote(4), 'promoted')
                first = mirror.get_artifact(
                    path, self.target('re1'), sha256=DIGEST)
                self.assertEqual(first.result(8), 'delivered')
                self.assertEqual(candidate.counts[path], 1)
            finally:
                mirror.close()

    def test_artifact_delivery_works_in_legacy_shadow_mode(self):
        # Replicas may be configured without release mode; the artifact path
        # uses the constructor primary directly (revision fixed at zero).
        path = '/legacy-art'
        with ArtifactServer() as primary, \
                ArtifactServer() as candidate, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            mirror = Mirror(
                primary.address, candidate.address,
                artifact_replicas=(r1.address, r2.address, r3.address))
            try:
                target = self.target('legacy')
                future = mirror.get_artifact(path, target, sha256=DIGEST)
                self.assertEqual(future.result(8), 'delivered')
                self.assertEqual(primary.counts[path], 1)
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                mirror.close()

    def test_write_failure_keeps_original_target(self):
        path = '/write'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            mirror = self.mirror(primary, (r1, r2, r3))
            bad_dir = os.path.join(self.workdir, 'missing-dir')
            target = os.path.join(bad_dir, 'x.bin')
            try:
                future = mirror.get_artifact(path, target, sha256=DIGEST)
                self.assertEqual(future.result(8), 'write failed')
                self.assertFalse(os.path.exists(target))
            finally:
                mirror.close()

    def test_primary_404_round_never_calls_replicas_under_load(self):
        path = '/not-found'
        with ArtifactServer() as primary, \
                ArtifactServer() as r1, ArtifactServer() as r2, \
                ArtifactServer() as r3:
            primary.set(path, mode='status', tail=404)
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                futures = [
                    mirror.get_artifact(path, self.target('nf%d' % i),
                                        sha256=DIGEST)
                    for i in range(4)]
                for future in futures:
                    self.assertEqual(future.result(5), 'http error')
                # Same revision and path share one round: a single primary
                # GET, and the 404 means the replicas are never contacted.
                self.assertEqual(primary.counts[path], 1)
                for r in (r1, r2, r3):
                    self.assertEqual(r.counts, {})
            finally:
                mirror.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
