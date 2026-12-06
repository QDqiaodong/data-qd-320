import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from demo import exercise, serve
from mirror import MAX_REVISION, Mirror, Reply


PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))


class ScriptedServer:
    """Threading loopback server with per-path scripts and observability."""

    def __init__(self, script):
        self._script = script
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.active = 0
        self.peak = 0
        self.counts = {}

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with outer.cond:
                    outer.active += 1
                    outer.peak = max(outer.peak, outer.active)
                    outer.cond.notify_all()
                    outer.counts[self.path] = outer.counts.get(self.path, 0) + 1
                try:
                    status, body = outer._script(self.path)
                    self.send_response(status)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    # Expected when a promotion revokes an in-flight shadow.
                    pass
                finally:
                    with outer.cond:
                        outer.active -= 1
                        outer.cond.notify_all()

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={'poll_interval': 0.01}, daemon=True)

    @property
    def address(self):
        return self.httpd.server_address

    def set_script(self, script):
        self._script = script

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.thread.join()
        self.httpd.server_close()

    def wait_active(self, count, timeout=2):
        with self.cond:
            deadline = time.time() + timeout
            while self.active < count and time.time() < deadline:
                self.cond.wait(max(0.0, deadline - time.time()))
            return self.active >= count

    def wait_idle(self, timeout=2):
        with self.cond:
            deadline = time.time() + timeout
            while self.active and time.time() < deadline:
                self.cond.wait(max(0.0, deadline - time.time()))
            return not self.active


def blocking_script(block, response=lambda path: (200, b'same:' + path.encode())):
    """Serve `response`, blocking while `block` event is clear."""

    def script(path):
        block.wait(2)
        return response(path)

    return script


def fixed_script(status=200, body=None):
    if body is None:
        return lambda path: (status, b'same:' + path.encode())
    return lambda path: (status, body)


def _wait_for(predicate, timeout=2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class MirrorTests(unittest.TestCase):
    # ------------------------------------------------------------ legacy mode

    def test_busy_shadow_never_replaces_or_blocks_primary_reply(self):
        self.assertEqual(exercise(), (Reply(200, b'primary'), 'body differs'))

    def test_status_difference_and_match_are_distinct(self):
        def primary(path):
            return 200, b'good'

        def candidate(path):
            return (200 if path == '/same' else 503), b'good'

        with serve(primary) as main, serve(candidate) as shadow:
            mirror = Mirror(main, shadow, slots=2)
            try:
                same = mirror.get('/same')
                different = mirror.get('/wrong')
                self.assertEqual(same.observation.result(2), 'match')
                self.assertEqual(different.observation.result(2),
                                 'status differs')
                self.assertEqual(different.response, Reply(200, b'good'))
            finally:
                mirror.close()

    def test_legacy_constructor_still_requires_capacity(self):
        with self.assertRaises(ValueError):
            Mirror(('127.0.0.1', 1), ('127.0.0.1', 2), slots=0)

    # ------------------------------------------------------------- validation

    def _release_mirror(self, primary, slots=2):
        state_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, state_dir, ignore_errors=True)
        return Mirror(primary, None, slots=slots, state_dir=state_dir), state_dir

    def test_release_slots_must_be_2_to_32(self):
        primary = ('127.0.0.1', 1)
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        for bad in (1, 33, 0):
            with self.assertRaises(ValueError):
                Mirror(primary, None, slots=bad, state_dir=d)
        with self.assertRaises(ValueError):
            Mirror(primary, ('127.0.0.1', 2), slots=2, state_dir=d)

    def test_stage_validates_arguments_and_preserves_state(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script()) as candidate:
            mirror, _ = self._release_mirror(primary.address)
            try:
                for bad_rev in (0, -1, MAX_REVISION, MAX_REVISION + 1, '1',
                                1.0):
                    with self.assertRaises(ValueError):
                        mirror.stage(bad_rev, candidate.address, ['/x'])
                for bad_endpoint in (None, ('host',), ('host', '80'),
                                     ('', 80), ('host', -1), ('host', 70000)):
                    with self.assertRaises(ValueError):
                        mirror.stage(1, bad_endpoint, ['/x'])
                for bad_paths in ([], ['/x'] * 0, tuple(['/x'] * 17),
                                  ['/x', '/x'], ['x'], ['//x'], ['/x#f'],
                                  ['/x y'], ['/' + 'a' * 1024]):
                    with self.assertRaises(ValueError):
                        mirror.stage(1, candidate.address, bad_paths)
                # No successful stage yet: get has no candidate.
                self.assertEqual(mirror.get('/x').observation.result(2),
                                 'skipped: no candidate')
                mirror.stage(1, candidate.address, ['/x'])
                with self.assertRaises(ValueError):
                    mirror.stage(1, candidate.address, ['/x'])
                with self.assertRaises(ValueError):
                    mirror.stage(2, candidate.address, [])
                # Failed monotonic check leaves revision 1 staged.
                self.assertEqual(mirror.get('/x').observation.result(2),
                                 'match')
                mirror.stage(3, candidate.address, ['/y'])
            finally:
                mirror.close()

    def test_stage_and_promote_require_release_mode(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script()) as candidate:
            mirror = Mirror(primary.address, candidate.address)
            try:
                with self.assertRaises(ValueError):
                    mirror.stage(1, candidate.address, ['/x'])
                with self.assertRaises(ValueError):
                    mirror.promote(1)
            finally:
                mirror.close()

    def test_state_dir_is_single_instance(self):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        endpoint = ('127.0.0.1', 1)
        first = Mirror(endpoint, None, slots=2, state_dir=d)
        try:
            with self.assertRaises(OSError):
                Mirror(endpoint, None, slots=2, state_dir=d)
        finally:
            first.close()
        # Lock released on close: a new instance may take over.
        second = Mirror(endpoint, None, slots=2, state_dir=d)
        second.close()

    # ------------------------------------------------------ basic release flow

    def test_no_candidate_future_and_promoted_primary_persist(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script(body=b'candidate')) as candidate:
            mirror, state_dir = self._release_mirror(primary.address)
            try:
                read = mirror.get('/warm')
                self.assertEqual(read.response, Reply(200, b'same:/warm'))
                self.assertEqual(read.observation.result(),
                                 'skipped: no candidate')
                mirror.stage(1, candidate.address, ['/warm'])
                with self.assertRaises(ValueError):
                    mirror.get('relative')
                read = mirror.get('/warm')
                self.assertEqual(read.observation.result(2), 'body differs')
                candidate.set_script(fixed_script())
                # First conclusion is permanent for the round.
                self.assertEqual(mirror.get('/warm').observation.result(2),
                                 'skipped: capacity')
                self.assertEqual(mirror.promote(1), 'mismatch')
            finally:
                mirror.close()

    def test_reopen_restores_primary_candidate_and_evidence(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script()) as candidate:
            mirror, state_dir = self._release_mirror(primary.address)
            mirror.stage(1, candidate.address, ['/warm', '/deferred'])
            read = mirror.get('/warm')
            self.assertEqual(read.observation.result(2), 'match')
            mirror.close()

            candidate.counts.clear()
            mirror = Mirror(primary.address, None, slots=2, state_dir=state_dir)
            try:
                # /warm is already evidenced; promotion must not refetch it.
                self.assertEqual(mirror.promote(1), 'promoted')
                self.assertNotIn('/warm', candidate.counts)
                self.assertIn('/deferred', candidate.counts)
            finally:
                mirror.close()

            mirror = Mirror(primary.address, None, slots=2, state_dir=state_dir)
            try:
                read = mirror.get('/warm')
                # Committed primary is the candidate endpoint.
                self.assertEqual(read.observation.result(),
                                 'skipped: no candidate')
            finally:
                mirror.close()
            self.assertEqual(candidate.counts.get('/warm'), 1)

    # ------------------------------------------------- preemption / slots (S1)

    def test_promotion_preempts_saturated_old_round_and_new_round_promotes(self):
        old_block = threading.Event()
        check_seen = threading.Event()
        with ScriptedServer(blocking_script(
                old_block, response=lambda path: (200, b'old-different'))) \
                as old_candidate, \
                ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(_notifying_script(check_seen)) as new_candidate:
            mirror, state_dir = self._release_mirror(primary.address)
            try:
                mirror.stage(1, old_candidate.address, ['/x'])
                held = [mirror.get('/x'), mirror.get('/x')]
                self.assertTrue(old_candidate.wait_active(2))
                self.assertEqual(
                    mirror.get('/x').observation.result(),
                    'skipped: capacity')

                # New round replaces the stuck one while old shadows hold slots.
                mirror.stage(2, new_candidate.address, ['/x'])
                outcome = {}

                def run_promote():
                    outcome['result'] = mirror.promote(2)

                worker = threading.Thread(target=run_promote)
                worker.start()
                self.assertTrue(check_seen.wait(2))
                # At check time: an old connection remains and total candidate
                # connections (old round + check) never exceed the two slots.
                self.assertGreaterEqual(old_candidate.active, 1)
                self.assertGreaterEqual(
                    mirror.live_candidate_connections, 1)
                self.assertLessEqual(
                    mirror.live_candidate_connections, 2)

                # Old round now resolves with a byte difference.
                old_block.set()
                worker.join(2)
                results = sorted(read.observation.result(2) for read in held)
                self.assertIn('body differs', results)
                self.assertTrue(
                    all(r in ('body differs', 'skipped: preempted')
                        for r in results))
                self.assertEqual(outcome['result'], 'promoted')

                # User traffic now leaves the committed candidate endpoint.
                before = dict(new_candidate.counts)
                read = mirror.get('/x')
                self.assertEqual(read.response, Reply(200, b'same:/x'))
                self.assertEqual(read.observation.result(),
                                 'skipped: no candidate')
                self.assertEqual(new_candidate.counts.get('/x'),
                                 before.get('/x', 0) + 1)
                self.assertEqual(old_candidate.peak, 2)
                self.assertLessEqual(mirror.peak_candidate_connections, 2)
            finally:
                mirror.close()

    def test_shadow_cap_never_exceeds_slots_even_without_promotion(self):
        block = threading.Event()
        with ScriptedServer(blocking_script(block)) as candidate, \
                ScriptedServer(fixed_script()) as primary:
            mirror, _ = self._release_mirror(primary.address, slots=3)
            try:
                mirror.stage(1, candidate.address, ['/a', '/b'])
                reads = [mirror.get('/a'), mirror.get('/b'),
                         mirror.get('/a'), mirror.get('/b')]
                self.assertTrue(candidate.wait_active(3))
                self.assertEqual(
                    reads[3].observation.result(), 'skipped: capacity')
                self.assertLessEqual(candidate.peak, 3)
                self.assertLessEqual(mirror.peak_candidate_connections, 3)
                block.set()
                for read in reads[:3]:
                    self.assertEqual(read.observation.result(2), 'match')
            finally:
                mirror.close()

    # ----------------------------------------------- mismatch rejection (S2)

    def test_promotion_checks_unevidenced_path_and_rejects_status_mismatch(self):
        def candidate_script(path):
            if path == '/bad':
                return 503, b'nope'
            return 200, b'same:/ok'

        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(candidate_script) as candidate:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(7, candidate.address, ['/ok', '/bad'])
                # Only /ok gets an ordinary matching shadow.
                self.assertEqual(mirror.get('/ok').observation.result(2),
                                 'match')
                self.assertEqual(mirror.promote(7), 'mismatch')
                # Promotion really probed the unevidenced registered path.
                self.assertGreaterEqual(candidate.counts.get('/bad', 0), 1)
                # Mismatch is durable evidence: immediate refusal, no refetch.
                candidate.counts.clear()
                self.assertEqual(mirror.promote(7), 'mismatch')
                self.assertEqual(candidate.counts, {})
            finally:
                mirror.close()

    def test_promotion_rejects_body_mismatch_on_checked_path(self):
        def candidate_script(path):
            if path == '/bad':
                return 200, b'different-bytes'
            return 200, b'same:' + path.encode()

        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(candidate_script) as candidate:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(3, candidate.address, ['/ok', '/bad'])
                self.assertEqual(mirror.get('/ok').observation.result(2),
                                 'match')
                self.assertEqual(mirror.promote(3), 'mismatch')
            finally:
                mirror.close()

    def test_staging_another_candidate_mid_promotion_returns_stale(self):
        block = threading.Event()
        entered = threading.Event()
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(blocking_script(block)) as slow, \
                ScriptedServer(fixed_script()) as replacement:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(1, slow.address, ['/x'])

                def run():
                    entered.set()
                    mirror.promote(1)

                worker = threading.Thread(target=run)
                worker.start()
                self.assertTrue(entered.wait(2))
                self.assertTrue(slow.wait_active(1))
                # Replace the candidate while the check is in flight.
                mirror.stage(2, replacement.address, ['/x'])
                block.set()
                worker.join(2)
                self.assertEqual(mirror.promote(1), 'stale')
                # The new round is independent and can be promoted cleanly.
                self.assertEqual(mirror.get('/x').observation.result(2),
                                 'match')
                self.assertEqual(mirror.promote(2), 'promoted')
            finally:
                mirror.close()

    def test_read_failure_is_not_evidence_and_promotion_reports_incomplete(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script()) as candidate:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(1, candidate.address, ['/x', '/y'])
                self.assertEqual(mirror.get('/x').observation.result(2),
                                 'match')
                # Kill the candidate: shadows fail, promotion must say incomplete.
                candidate.httpd.shutdown()
                candidate.thread.join()
                candidate.httpd.server_close()
                read = mirror.get('/y')
                self.assertEqual(read.observation.result(2),
                                 'candidate unavailable')
                self.assertEqual(mirror.promote(1), 'incomplete')
            finally:
                mirror.close()

    def test_promotion_busy_and_stale(self):
        block = threading.Event()
        entered = threading.Event()
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(blocking_script(block)) as slow, \
                ScriptedServer(fixed_script()) as other:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(1, slow.address, ['/x'])

                def slow_promote():
                    entered.set()
                    mirror.promote(1)

                worker = threading.Thread(target=slow_promote)
                worker.start()
                self.assertTrue(entered.wait(2))
                self.assertTrue(slow.wait_active(1))
                # Overlapping promotion is rejected as busy.
                self.assertEqual(mirror.promote(1), 'busy')
                block.set()
                worker.join(2)

                mirror.stage(2, other.address, ['/x'])
                self.assertEqual(mirror.promote(1), 'stale')
                self.assertEqual(mirror.promote(99), 'stale')
            finally:
                mirror.close()

    # --------------------------------------------- round / evidence isolation

    def test_old_round_results_never_overwrite_new_round_evidence(self):
        block = threading.Event()
        with ScriptedServer(blocking_script(
                block, response=lambda path: (200, b'old-different'))) \
                as first_candidate, \
                ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(lambda path: (500, b'boom')) as second_candidate:
            mirror, _ = self._release_mirror(primary.address)
            try:
                mirror.stage(1, first_candidate.address, ['/x'])
                old_read = mirror.get('/x')
                self.assertTrue(first_candidate.wait_active(1))
                mirror.stage(2, second_candidate.address, ['/x'])
                block.set()
                # Old shadow settles its own (differing) result...
                self.assertEqual(old_read.observation.result(2), 'body differs')
                # ...but the new round has no evidence and probes for itself,
                # finding the status mismatch.
                self.assertEqual(mirror.promote(2), 'mismatch')
                self.assertEqual(mirror.promote(1), 'stale')
            finally:
                mirror.close()

    def test_skipped_and_revoked_shadows_are_not_evidence(self):
        block = threading.Event()

        def candidate_script(path):
            if path == '/stuck':
                block.wait(5)
            return 200, b'same:' + path.encode()

        with ScriptedServer(candidate_script) as candidate, \
                ScriptedServer(fixed_script()) as primary:
            mirror, state_dir = self._release_mirror(primary.address)
            try:
                mirror.stage(1, candidate.address, ['/x', '/stuck'])
                held = [mirror.get('/stuck'), mirror.get('/stuck')]
                self.assertTrue(candidate.wait_active(2))
                # Both candidate slots are occupied: further shadows skip.
                self.assertEqual(mirror.get('/other').observation.result(),
                                 'skipped: capacity')
                self.assertEqual(mirror.live_candidate_connections, 2)
                # Promotion first checks /x, which is answered immediately on
                # a fresh connection, so one stuck shadow must be revoked to
                # make room while the other keeps occupying a slot.
                promotion = {}
                worker = threading.Thread(
                    target=lambda: promotion.update(result=mirror.promote(1)))
                worker.start()
                self.assertTrue(_wait_for(
                    lambda: any(f.observation.done() and
                                f.observation.result() == 'skipped: preempted'
                                for f in held), timeout=2))
                # The check's own candidate connection now holds a slot; the
                # whole promotion never exceeds the two-slot budget, and at
                # least one candidate connection is live.
                self.assertTrue(_wait_for(
                    lambda: mirror.live_candidate_connections >= 1, timeout=2))
                self.assertLessEqual(mirror.live_candidate_connections, 2)
                # /x is evidenced; release the remaining stuck shadow so the
                # check's /stuck GET can complete.
                block.set()
                worker.join(2)
                self.assertEqual(promotion['result'], 'promoted')
                results = sorted(read.observation.result(2) for read in held)
                # Exactly one shadow was revoked; a read failure on the other
                # shadow is not evidence, so promotion did its own GETs.
                self.assertIn('skipped: preempted', results)
                self.assertTrue(all(r in ('match', 'candidate unavailable',
                                          'skipped: preempted')
                                    for r in results))
                self.assertEqual(results.count('skipped: preempted'), 1)
                # The whole promotion never oversubscribed the slot budget.
                self.assertLessEqual(mirror.peak_candidate_connections, 2)
            finally:
                mirror.close()
            with open(os.path.join(state_dir, 'mirror-state.json')) as handle:
                state = json.load(handle)
            self.assertIsNone(state['candidate'])
            self.assertEqual(state['rounds'], {})

    # ---------------------------------------------- evidence persistence fault

    @unittest.skipIf(hasattr(os, 'geteuid') and os.geteuid() == 0,
                     'root bypasses directory permissions')
    def test_evidence_persist_failure_poisons_instance_until_new_round(self):
        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(fixed_script()) as candidate:
            mirror, state_dir = self._release_mirror(primary.address)
            try:
                mirror.stage(1, candidate.address, ['/x'])
                os.chmod(state_dir, 0o500)
                read = mirror.get('/x')
                self.assertEqual(read.observation.result(2),
                                 'evidence unavailable')
                self.assertEqual(mirror.promote(1), 'incomplete')
            finally:
                os.chmod(state_dir, 0o700)
                # A fresh round clears the poisoned flag.
                mirror.stage(2, candidate.address, ['/x'])
                self.assertEqual(mirror.get('/x').observation.result(2),
                                 'match')
                self.assertEqual(mirror.promote(2), 'promoted')
                mirror.close()

    # --------------------------------------- crash mid-check / reopen (S3)

    def test_process_exit_mid_promotion_resumes_from_committed_primary(self):
        defer_block = threading.Event()
        deferred_seen = threading.Event()

        def candidate_script(path):
            if path == '/deferred':
                deferred_seen.set()
                defer_block.wait(5)
            return 200, b'same:' + path.encode()

        with ScriptedServer(fixed_script()) as primary, \
                ScriptedServer(candidate_script) as candidate:
            state_dir = tempfile.mkdtemp()
            self.addCleanup(shutil.rmtree, state_dir, ignore_errors=True)
            helper = self._write_helper()
            env = dict(os.environ, PYTHONPATH=PROJECT_DIR)
            args = [state_dir, str(primary.address[1]),
                    str(candidate.address[1])]

            def run(command):
                return subprocess.run(
                    [sys.executable, '-I', helper, command, *args],
                    capture_output=True, text=True, timeout=10, env=env)

            staged = run('stage')
            self.assertEqual(staged.returncode, 0, staged.stderr)
            self.assertEqual(staged.stdout.strip(), 'warm=match')

            # Start promotion in a child, then kill it while /deferred is open.
            proc = subprocess.Popen(
                [sys.executable, '-I', helper, 'promote', *args],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                env=env)
            try:
                self.assertTrue(deferred_seen.wait(3))
                time.sleep(0.1)  # ensure the candidate read is in flight
            finally:
                proc.kill()
                proc.wait(5)
                proc.stdout.close()
                proc.stderr.close()

            # Reopen: still served from the committed primary.
            mirror = Mirror(primary.address, None, slots=2,
                            state_dir=state_dir)
            try:
                primary.counts.clear()
                candidate.counts.clear()
                read = mirror.get('/warm')
                self.assertEqual(read.response, Reply(200, b'same:/warm'))
                self.assertEqual(primary.counts.get('/warm'), 1)
                self.assertNotIn('/warm', candidate.counts)
            finally:
                mirror.close()

            # Resume: only the missing /deferred path needs checking.
            defer_block.set()
            resumed = run('promote')
            self.assertEqual(resumed.returncode, 0, resumed.stderr)
            self.assertEqual(resumed.stdout.strip(), 'promoted')
            self.assertEqual(candidate.counts.get('/warm', 0), 0)
            self.assertEqual(candidate.counts.get('/deferred'), 1)

            # Reopen again: traffic now leaves the new primary.
            mirror = Mirror(primary.address, None, slots=2,
                            state_dir=state_dir)
            try:
                primary.counts.clear()
                candidate.counts.clear()
                mirror.get('/warm')
                self.assertEqual(candidate.counts.get('/warm'), 1)
                self.assertEqual(primary.counts.get('/warm', 0), 0)
            finally:
                mirror.close()

    @staticmethod
    def _write_helper():
        helper_dir = tempfile.mkdtemp()
        path = os.path.join(helper_dir, 'mirror_helper.py')
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write(textwrap.dedent('''
                import sys

                sys.path.insert(0, %r)
                from mirror import Mirror

                state_dir, primary_port, candidate_port = sys.argv[2:5]
                primary = ('127.0.0.1', int(primary_port))
                candidate = ('127.0.0.1', int(candidate_port))
                command = sys.argv[1]

                mirror = Mirror(primary, None, slots=2, state_dir=state_dir)
                try:
                    if command == 'stage':
                        mirror.stage(1, candidate, ['/warm', '/deferred'])
                        result = mirror.get('/warm').observation.result(5)
                        print('warm=' + result, flush=True)
                    elif command == 'promote':
                        print(mirror.promote(1), flush=True)
                finally:
                    mirror.close()
            ''' % PROJECT_DIR))
        return path


def _notifying_script(event):
    def script(path):
        event.set()
        return 200, b'same:' + path.encode()

    return script


if __name__ == '__main__':
    unittest.main(verbosity=2)
