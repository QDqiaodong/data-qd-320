"""Tests for mirror.DeploymentStore: atomic whole-generation deployment.

Covers manifest validation, generation views and pinning, content reuse,
byte-budget enforcement (including a view held by another process), the
cross-process install lock, result propagation and crash recovery.

The cross-process scenarios double as a helper script when invoked directly::

    python3 -I test_deployment_store.py runner <root> <max_bytes>
    python3 -I test_deployment_store.py install-one <root> <max> \
        <p0port> <r1port> <r2port> <r3port> <mode>
    python3 -I test_deployment_store.py view <root> <max> <names>
"""
import hashlib
import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from mirror import DeploymentStore, Mirror  # noqa: E402


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def wait_for(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class ScriptedServer:
    """Loopback server: path -> body dict, plus gated streaming handlers."""

    def __init__(self):
        self.routes = {}
        self.streamers = {}
        self.counts = {}
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with outer.cond:
                    outer.counts[self.path] = outer.counts.get(self.path, 0) + 1
                    outer.cond.notify_all()
                try:
                    streamer = outer.streamers.get(self.path)
                    if streamer is not None:
                        streamer(self)
                        return
                    body = outer.routes.get(self.path)
                    if body is None:
                        self.send_response(404)
                        self.send_header('Content-Length', '2')
                        self.end_headers()
                        self.wfile.write(b'no')
                        return
                    self.send_response(200)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    with outer.cond:
                        outer.cond.notify_all()

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={'poll_interval': 0.01}, daemon=True)

    @property
    def port(self):
        return self.httpd.server_address[1]

    def address(self):
        return ('127.0.0.1', self.port)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.thread.join()
        self.httpd.server_close()

    def wait_count(self, path, count, timeout=5):
        with self.cond:
            deadline = time.time() + timeout
            while self.counts.get(path, 0) < count and time.time() < deadline:
                self.cond.wait(max(0.0, deadline - time.time()))
            return self.counts.get(path, 0) >= count


class StoreTestBase(unittest.TestCase):
    def setUp(self):
        self.workdir = tempfile.mkdtemp(prefix='ds-test-')
        self.children = []

    def tearDown(self):
        for proc in self.children:
            with contextlib.suppress(Exception):
                proc.kill()
                proc.wait(timeout=5)
        shutil.rmtree(self.workdir, ignore_errors=True)

    def path(self, *parts):
        return os.path.join(self.workdir, *parts)

    def store(self, name='store', max_bytes=64 * 1024 * 1024):
        return DeploymentStore(self.path(name), max_bytes)

    def mirror(self, primary, replicas, state_dir=None):
        kwargs = dict(slots=2, artifact_replicas=tuple(r.address()
                                                       for r in replicas))
        if state_dir is not None:
            kwargs['state_dir'] = state_dir
        return Mirror(primary.address(), None, **kwargs)

    def spawn_helper(self, *args, stdin=False):
        proc = subprocess.Popen(
            [sys.executable, '-I', os.path.abspath(__file__), *args],
            stdin=subprocess.PIPE if stdin else None,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=PROJECT_DIR)
        self.children.append(proc)
        return proc


class ValidationTests(StoreTestBase):
    def test_constructor_requires_positive_int(self):
        for bad in (0, -1, 1.5, '1024', True, None):
            with self.assertRaises(ValueError):
                DeploymentStore(self.path('s-%r' % (bad,)), bad)

    def test_same_max_bytes_is_recorded_and_checked(self):
        root = self.path('meta')
        DeploymentStore(root, 4096)
        DeploymentStore(root, 4096)  # same budget reopens fine
        with self.assertRaises(ValueError):
            DeploymentStore(root, 8192)  # mismatched shared-directory budget

    def test_manifest_validation(self):
        store = self.store()
        digest = 'a' * 64
        valid_entry = ('n1', '/x', 10, sha256(b'0123456789'))
        bad_manifests = [
            None,
            'manifest',
            [],
            [valid_entry] * 9,
            [('bad name', '/x', 10, digest)],
            [('-lead', '/x', 10, digest)],
            [('_lead', '/x', 10, digest)],
            [('a' * 65, '/x', 10, digest)],
            [('ok', 'relative', 10, digest)],
            [('ok', '/x#frag', 10, digest)],
            [('ok', '/x', 0, digest)],
            [('ok', '/x', 9 * 1024 * 1024, digest)],
            [('ok', '/x', True, digest)],
            [('ok', '/x', 10, 'A' * 64)],
            [('ok', '/x', 10, '0' * 63)],
            [('dup', '/x', 10, digest), ('dup', '/y', 10, digest)],
            [('n1', '/x', 10, digest), ('n2', '/y', 11, digest)],
            [('n1', '/x', 10, digest), ('n2', '/y', 10, digest, 'extra')],
        ]
        for manifest in bad_manifests:
            # Validation happens before the mirror is touched, so None is safe.
            with self.assertRaises(ValueError, msg='manifest=%r' % (manifest,)):
                store.install(None, manifest)

    def test_empty_store_has_no_view(self):
        store = self.store()
        with self.assertRaises(FileNotFoundError):
            store.open_view()
        self.assertEqual(store.payload_bytes(), 0)


class InstallViewTests(StoreTestBase):
    def test_install_publishes_atomically_and_views_are_isolated(self):
        body_a = b'A' * 1000
        body_b = bytes(range(256)) * 100
        da, db = sha256(body_a), sha256(body_b)
        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            primary.routes.update({'/a': body_a, '/b': body_b})
            mirror = self.mirror(primary, (r1, r2, r3))
            store = self.store()
            try:
                self.assertEqual(store.install(
                    mirror, [('alpha', '/a', len(body_a), da),
                             ('beta', '/b', len(body_b), db)]), 'installed')
                self.assertEqual(store.payload_bytes(),
                                 len(body_a) + len(body_b))

                old_view = store.open_view()
                self.assertEqual(old_view.read('alpha'), body_a)
                self.assertEqual(old_view.read('beta'), body_b)
                with self.assertRaises(KeyError) as ctx:
                    old_view.read('missing')
                self.assertEqual(ctx.exception.args[0], 'missing')

                # Second generation: shared content reused under a new name and
                # a changed request path; one new body replaces beta.
                body_c = b'C' * 500
                dc = sha256(body_c)
                primary.routes['/c'] = body_c
                manifest2 = [
                    ('alpha-renamed', '/a-changed-path', len(body_a), da),
                    ('gamma', '/c', len(body_c), dc),
                ]
                self.assertEqual(store.install(mirror, manifest2), 'installed')
                self.assertEqual(primary.counts.get('/a-changed-path', 0), 0)
                self.assertEqual(primary.counts['/a'], 1)  # gen1 only
                self.assertEqual(primary.counts['/c'], 1)

                new_view = store.open_view()
                self.assertEqual(new_view.read('alpha-renamed'), body_a)
                self.assertEqual(new_view.read('gamma'), body_c)
                # The old view keeps the old mapping, including a name it never
                # read before this moment.
                self.assertEqual(old_view.read('beta'), body_b)
                self.assertEqual(old_view.read('alpha'), body_a)
                old_view.close()
                new_view.close()
            finally:
                mirror.close()

    def test_busy_when_install_lock_held(self):
        store = self.store()
        lock_fh = open(store._lock_path, 'a+')
        import fcntl
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with ScriptedServer() as primary, ScriptedServer() as r1, \
                    ScriptedServer() as r2, ScriptedServer() as r3:
                mirror = self.mirror(primary, (r1, r2, r3))
                try:
                    self.assertEqual(
                        store.install(mirror, [('n', '/x', 1, sha256(b'x'))]),
                        'busy')
                finally:
                    mirror.close()
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            lock_fh.close()

    def test_source_and_verification_results_propagate(self):
        body = b'real-body'
        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            mirror = self.mirror(primary, (r1, r2, r3))
            store = self.store()
            try:
                # Digest mismatch: served bytes hash differently.
                primary.routes['/m'] = body
                result = store.install(
                    mirror, [('n', '/m', len(body), sha256(b'other'))])
                self.assertEqual(result, 'digest mismatch')
                self.assertIsNone(store._read_current_generation())
                self.assertEqual(os.listdir(store._blobs_dir), [])

                # Non-5xx HTTP status settles as http error without replicas.
                primary.routes.pop('/m', None)
                primary.counts.clear()
                # /missing is absent from the route table -> server replies 404.
                result = store.install(
                    mirror, [('n', '/missing', 2, sha256(b'no'))])
                self.assertEqual(result, 'http error')
                self.assertEqual(r1.counts, {})
                self.assertEqual(r2.counts, {})
                self.assertEqual(r3.counts, {})

                # Correct digest but wrong declared length -> size mismatch.
                real = b'x' * 100
                primary.routes['/sized'] = real
                result = store.install(
                    mirror, [('n', '/sized', 99, sha256(real))])
                self.assertEqual(result, 'size mismatch')
                self.assertIsNone(store._read_current_generation())
            finally:
                mirror.close()

    @unittest.skipIf(hasattr(os, 'geteuid') and os.geteuid() == 0,
                     'root bypasses directory permissions')
    def test_commit_write_failure_returns_write_failed_and_keeps_old_gen(self):
        body = b'write-fail-body' * 10
        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            primary.routes['/wf'] = body
            mirror = self.mirror(primary, (r1, r2, r3))
            store = self.store()
            try:
                # Block generation-record writes after the body is fetched.
                os.chmod(store._gens_dir, 0o500)
                result = store.install(
                    mirror, [('n', '/wf', len(body), sha256(body))])
                self.assertEqual(result, 'write failed')
                # No generation was ever published.
                self.assertIsNone(store._read_current_generation())
                with self.assertRaises(FileNotFoundError):
                    store.open_view()
            finally:
                os.chmod(store._gens_dir, 0o700)
                mirror.close()

    def test_budget_keeps_live_old_view_and_reclaims_after_close(self):
        budget = 10
        store = DeploymentStore(self.path('small'), budget)
        old, new, newer = b'O' * 5, b'N' * 5, b'M'
        do, dn, dm = sha256(old), sha256(new), sha256(newer)
        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            primary.routes.update({'/old': old, '/new': new, '/newer': newer})
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                self.assertEqual(store.install(
                    mirror, [('old', '/old', 5, do)]), 'installed')
                old_view = store.open_view()
                self.assertEqual(old_view.read('old'), old)

                self.assertEqual(store.install(
                    mirror, [('new', '/new', 5, dn)]), 'installed')
                self.assertEqual(store.payload_bytes(), 10)
                new_view = store.open_view()
                self.assertEqual(new_view.read('new'), new)

                # Current gen (new=5) plus live old view (old=5) are retained;
                # the 1-byte replacement cannot fit -> no fetch.
                self.assertEqual(store.install(
                    mirror, [('newer', '/newer', 1, dm)]), 'no space')
                self.assertEqual(primary.counts.get('/newer', 0), 0)
                self.assertEqual(store.payload_bytes(), 10)
                self.assertEqual(old_view.read('old'), old)

                old_view.close()
                # The next install's recovery reaps the closed view pin and
                # the old blob; current new(5) + newer(1) fits.
                self.assertEqual(store.install(
                    mirror, [('newer', '/newer', 1, dm)]), 'installed')
                self.assertEqual(primary.counts['/newer'], 1)
                self.assertEqual(new_view.read('new'), new)  # still pinned
                new_view.close()
            finally:
                mirror.close()


class BindingAndPromoteTests(StoreTestBase):
    """Install binds to the approved primary/version captured at its start."""

    def test_concurrent_promote_does_not_rewrite_binding(self):
        size_a, size_b = 2 * 1024 * 1024, 2 * 1024 * 1024
        body_a = (bytes(range(256)) * (size_a // 256) + b'')[:size_a]
        body_b = (bytes((i * 17 + 3) % 256 for i in range(256))
                  * (size_b // 256))[:size_b]
        da, db = sha256(body_a), sha256(body_b)
        promo_body = b'promo-match-body'

        a_started = threading.Event()
        release_a = threading.Event()

        def stream_a(handler):
            a_started.set()
            release_a.wait(15)
            handler.send_response(200)
            handler.send_header('Content-Length', str(len(body_a)))
            handler.end_headers()
            handler.wfile.write(body_a)

        with ScriptedServer() as p0, ScriptedServer() as p1, \
                ScriptedServer() as r1, ScriptedServer() as r2, \
                ScriptedServer() as r3:
            p0.streamers['/a'] = stream_a
            p0.routes['/b'] = body_b
            p0.routes['/promo/warm'] = promo_body
            p1.routes['/promo/warm'] = promo_body
            state_dir = self.path('mirror-state')
            mirror = Mirror(p0.address(), None, slots=2, state_dir=state_dir,
                            artifact_replicas=(r1.address(), r2.address(),
                                               r3.address()))
            store = self.store(max_bytes=64 * 1024 * 1024)
            outcome = {}

            def install_worker():
                outcome['result'] = store.install(mirror, [
                    ('art-a', '/a', size_a, da),
                    ('art-b', '/b', size_b, db),
                ])

            worker = threading.Thread(target=install_worker, daemon=True)
            worker.start()
            try:
                self.assertTrue(a_started.wait(5))
                # First request is in flight; the second has not been sent.
                time.sleep(0.2)
                self.assertEqual(p0.counts.get('/b', 0), 0)
                mirror.stage(1, p1.address(), ['/promo/warm'])
                evidence = mirror.get('/promo/warm').observation.result(10)
                self.assertEqual(evidence, 'match')
                self.assertEqual(mirror.promote(1), 'promoted')
                release_a.set()
                worker.join(30)
                self.assertFalse(worker.is_alive())
                self.assertEqual(outcome.get('result'), 'installed')
                # Both bound fetches used the install-start primary P0.
                self.assertGreaterEqual(p0.counts.get('/a', 0), 1)
                self.assertEqual(p0.counts.get('/b'), 1)
                self.assertEqual(p1.counts.get('/a', 0), 0)
                self.assertEqual(p1.counts.get('/b', 0), 0)
                view = store.open_view()
                self.assertEqual(view.read('art-a'), body_a)
                self.assertEqual(view.read('art-b'), body_b)
                view.close()
            finally:
                release_a.set()
                worker.join(10)
                mirror.close()


class CrossProcessTests(StoreTestBase):
    BUDGET = 30  # compact arithmetic: 10 shared + 10 old + 5 + 5

    def test_runner_process_view_pin_kill_and_retry(self):
        root = self.path('cross-store')
        store = DeploymentStore(root, self.BUDGET)
        shared, old_cfg = b'S' * 10, b'O' * 10
        a1, b1 = b'A' * 5, b'B' * 5
        a2, b2 = b'X' * 5, b'Y' * 5
        ds, dc = sha256(shared), sha256(old_cfg)
        da1, db1 = sha256(a1), sha256(b1)
        da2, db2 = sha256(a2), sha256(b2)
        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            primary.routes.update({
                '/s': shared, '/c': old_cfg, '/a1': a1, '/b1': b1,
                '/a2': a2, '/b2': b2})
            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                self.assertEqual(store.install(mirror, [
                    ('shared', '/s', 10, ds), ('old.conf', '/c', 10, dc)]),
                    'installed')
            finally:
                mirror.close()

            runner = self.spawn_helper('runner', root, str(self.BUDGET),
                                       stdin=True)
            ready = runner.stdout.readline().strip()
            self.assertTrue(ready.startswith('READY gen-'), ready)

            def runner_read(name):
                runner.stdin.write('read %s\n' % name)
                runner.stdin.flush()
                return runner.stdout.readline().strip()

            try:
                mirror = self.mirror(primary, (r1, r2, r3))
                try:
                    # Gen2: shared renamed + two 5-byte artifacts; reuse.
                    self.assertEqual(store.install(mirror, [
                        ('shared-new', '/s-renamed', 10, ds),
                        ('art-a', '/a1', 5, da1),
                        ('art-b', '/b1', 5, db1)]), 'installed')
                    self.assertEqual(store.payload_bytes(), 30)
                    # The runner still reads gen1, including the never-read
                    # old config, through its pinned hard links.
                    self.assertEqual(runner_read('old.conf'),
                                     'OK 10 %s' % dc)
                    self.assertEqual(runner_read('shared'),
                                     'OK 10 %s' % ds)

                    # Gen3 replaces the two 5-byte artifacts; old view alive
                    # -> 30 retained + 10 new > 30 -> no space, no requests.
                    before = dict(primary.counts)
                    self.assertEqual(store.install(mirror, [
                        ('shared-new', '/s-renamed', 10, ds),
                        ('art-a2', '/a2', 5, da2),
                        ('art-b2', '/b2', 5, db2)]), 'no space')
                    self.assertEqual(primary.counts.get('/a2', 0),
                                     before.get('/a2', 0))
                    self.assertEqual(primary.counts.get('/b2', 0),
                                     before.get('/b2', 0))
                finally:
                    mirror.close()
            finally:
                runner.kill()
                runner.wait(timeout=10)
                with contextlib.suppress(Exception):
                    runner.stdin.close()
                runner.stdout.close()
                runner.stderr.close()
                self.children.remove(runner)
            time.sleep(0.2)

            mirror = self.mirror(primary, (r1, r2, r3))
            try:
                # Stale marker is reaped; old 10-byte config freed; the retry
                # fits exactly: current gen2 (10+5+5=20) + new pair (10).
                self.assertEqual(store.install(mirror, [
                    ('shared-new', '/s-renamed', 10, ds),
                    ('art-a2', '/a2', 5, da2),
                    ('art-b2', '/b2', 5, db2)]), 'installed')
                self.assertEqual(store.payload_bytes(), 20)
                self.assertEqual(primary.counts['/a2'], 1)
                self.assertEqual(primary.counts['/b2'], 1)
            finally:
                mirror.close()

            out = self.spawn_helper('view', root, str(self.BUDGET),
                                   'shared-new,art-a2,art-b2')
            stdout, stderr = out.communicate(timeout=30)
            self.assertEqual(out.returncode, 0, stderr)
            self.assertIn('payload=20', stdout)
            self.assertIn('READ shared-new 10 %s' % ds, stdout)
            self.assertIn('READ art-a2 5 %s' % da2, stdout)
            self.assertIn('READ art-b2 5 %s' % db2, stdout)

    def test_killed_install_mid_download_leaves_published_gen_and_retries(self):
        root = self.path('crash-store')
        max_bytes = 16 * 1024 * 1024
        old_body = b'O' * 200
        crash_body = bytes((i * 13 + 5) % 256 for i in range(300_000))
        do, dcb = sha256(old_body), sha256(crash_body)
        crash_seen = threading.Event()
        release_crash = threading.Event()

        def crash_stream(handler):
            handler.send_response(200)
            handler.send_header('Content-Length', str(len(crash_body)))
            handler.end_headers()
            handler.wfile.write(crash_body[:150_000])
            handler.wfile.flush()
            crash_seen.set()
            release_crash.wait(15)
            with contextlib.suppress(OSError):
                handler.wfile.write(crash_body[150_000:])

        with ScriptedServer() as primary, ScriptedServer() as r1, \
                ScriptedServer() as r2, ScriptedServer() as r3:
            primary.routes['/old'] = old_body
            primary.streamers['/crash'] = crash_stream
            ports = [primary.port, r1.port, r2.port, r3.port]

            base = self.spawn_helper('install-one', root, str(max_bytes),
                                     *map(str, ports), 'base')
            out, err = base.communicate(timeout=30)
            self.assertEqual(base.returncode, 0, err)
            self.assertIn('install=installed', out)
            self.children.remove(base)

            crashed = self.spawn_helper('install-one', root, str(max_bytes),
                                        *map(str, ports), 'crash')
            try:
                self.assertTrue(crash_seen.wait(5))
                time.sleep(0.3)
                crashed.kill()
                rc = crashed.wait(timeout=10)
                self.assertLess(rc, 0)
                crashed.communicate(timeout=10)
            finally:
                release_crash.set()
                self.children.remove(crashed)

            # Reopen in a fresh process: the previous generation is intact.
            view = self.spawn_helper('view', root, str(max_bytes), 'oldgen')
            out, err = view.communicate(timeout=30)
            self.assertEqual(view.returncode, 0, err)
            self.assertIn('READ oldgen %d %s' % (len(old_body), do), out)
            self.children.remove(view)

            # Serve the complete body and retry the identical install.
            primary.streamers.pop('/crash', None)
            primary.routes['/crash'] = crash_body
            retry = self.spawn_helper('install-one', root, str(max_bytes),
                                     *map(str, ports), 'retry')
            out, err = retry.communicate(timeout=30)
            self.assertEqual(retry.returncode, 0, err)
            self.assertIn('install=installed', out)
            self.children.remove(retry)

            view = self.spawn_helper('view', root, str(max_bytes), 'newbody')
            out, err = view.communicate(timeout=30)
            self.assertEqual(view.returncode, 0, err)
            self.assertIn('READ newbody %d %s' % (len(crash_body), dcb), out)
            self.children.remove(view)


# ------------------------------------------------------------- helper entry

def _helper_runner(root, max_bytes):
    store = DeploymentStore(root, max_bytes)
    with store.open_view() as view:
        print('READY %s' % view.generation, flush=True)
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            cmd, _, name = line.partition(' ')
            if cmd == 'read':
                try:
                    data = view.read(name)
                    print('OK %d %s' % (len(data), sha256(data)), flush=True)
                except KeyError:
                    print('KEYERROR', flush=True)


def _helper_view(root, max_bytes, names):
    store = DeploymentStore(root, max_bytes)
    print('payload=%d' % store.payload_bytes(), flush=True)
    with store.open_view() as view:
        for name in names.split(','):
            data = view.read(name)
            print('READ %s %d %s' % (name, len(data), sha256(data)),
                  flush=True)


def _helper_install_one(root, max_bytes, ports, mode):
    p0, r1, r2, r3 = [('127.0.0.1', int(p)) for p in ports]
    mirror = Mirror(p0, None, slots=2,
                    artifact_replicas=(r1, r2, r3))
    store = DeploymentStore(root, max_bytes)
    try:
        if mode == 'base':
            manifest = [('oldgen', '/old', 200,
                        sha256(b'O' * 200))]
        elif mode == 'crash':
            body = bytes((i * 13 + 5) % 256 for i in range(300_000))
            manifest = [('newbody', '/crash', len(body), sha256(body))]
        elif mode == 'retry':
            body = bytes((i * 13 + 5) % 256 for i in range(300_000))
            manifest = [('newbody', '/crash', len(body), sha256(body))]
        else:
            raise SystemExit('unknown helper mode %s' % mode)
        print('install=%s' % store.install(mirror, manifest), flush=True)
    finally:
        mirror.close()


if __name__ == '__main__':
    argv = sys.argv[1:]
    if argv and argv[0] == 'runner':
        _helper_runner(argv[1], int(argv[2]))
    elif argv and argv[0] == 'view':
        _helper_view(argv[1], int(argv[2]), argv[3])
    elif argv and argv[0] == 'install-one':
        _helper_install_one(argv[1], int(argv[2]), argv[3:7], argv[7])
    else:
        unittest.main(verbosity=2)
