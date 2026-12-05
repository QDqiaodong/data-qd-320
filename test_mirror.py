import unittest

from demo import exercise, serve
from mirror import Mirror, Reply


class MirrorTests(unittest.TestCase):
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
                self.assertEqual(different.observation.result(2), 'status differs')
                self.assertEqual(different.response, Reply(200, b'good'))
            finally:
                mirror.close()
