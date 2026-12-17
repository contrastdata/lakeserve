"""Exercise actual lld replays on a small executable, without requiring perf privileges."""
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import layout


class Samples(unittest.TestCase):
    def test_only_exact_image_and_include_unresolved(self):
        image = '/tmp/work (1)/training'
        events = ['  a alpha (' + image + ')\n', '  b [unknown] (' + image + ')\n',
                  '  c delta (/other/training)\n', '  d (' + image + ')\n', '\n']
        self.assertEqual(layout.count_samples(events, image), {'alpha': 1, '[unknown]': 2})


LLD = os.environ.get('LLD') or shutil.which('ld.lld')


@unittest.skipUnless(LLD and shutil.which('gcc'), 'set LLD to the path to ld.lld and install gcc')
class Replay(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix='test layout ')
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.binary, self.repro, self.out = root / 'base', root / 'link', root / 'result'
        (root / 'test.c').write_text("""
            int alpha(int n) { return n + 2; }
            void cold(void) { __asm__(".space 131072"); }
            int beta(int n) { return n + 3; }
            int main(void) { return alpha(1) + beta(2) != 8; }
        """)
        subprocess.run(['gcc', '-B' + str(Path(LLD).parent), '-fuse-ld=lld', '-ffunction-sections',
                        'test.c', '-o', 'base', '-Wl,--strip-all,--reproduce=link.tar'],
                       cwd=root, check=True)
        subprocess.run(['tar', '-xf', 'link.tar'], cwd=root, check=True)

    def build(self, **counts):
        return layout.build(self.binary, self.repro, LLD, self.out, lambda *_: Counter(counts))

    def test_reorder_and_preserve_original(self):
        original = layout.sha256(self.binary)
        report = self.build(beta=6000, alpha=4000)
        self.assertEqual(report, json.loads((self.out / 'layout.json').read_text()))
        self.assertEqual(report['original'], original)
        self.assertEqual(layout.sha256(self.binary), original)
        self.assertEqual(report['candidate'], layout.sha256(self.out / 'lakeserve'))
        self.assertLess(report['pages_after'], report['pages_before'])
        self.assertEqual((self.out / 'functions.order').read_text(), 'alpha\nbeta\n')
        with self.assertRaises(FileExistsError):
            self.build(alpha=10000)
        self.assertEqual(layout.sha256(self.out / 'lakeserve'), report['candidate'])

    def test_reject_mismatched_binary_before_profiling(self):
        self.binary.write_bytes(self.binary.read_bytes() + b'changed')
        with self.assertRaisesRegex(ValueError, 'do not reproduce'):
            layout.build(self.binary, self.repro, LLD, self.out, lambda *_: self.fail())
        self.assertFalse(self.out.exists())

    def test_failed_training_leaves_no_artifacts(self):
        def fail(image, work):
            self.assertEqual(layout.code(image), layout.code(self.binary))
            (work / 'training.perf').touch()
            raise RuntimeError('training failed')

        before = set(self.out.parent.iterdir())
        with self.assertRaisesRegex(RuntimeError, 'training failed'):
            layout.build(self.binary, self.repro, LLD, self.out, fail)
        self.assertEqual(set(self.out.parent.iterdir()), before)

    def test_reject_insufficient_profile(self):
        for counts in [{'alpha': 9999}, {'alpha': 9400, 'unknown': 600}]:
            with self.subTest(counts=counts), self.assertRaisesRegex(ValueError, 'coverage'):
                self.build(**counts)
            self.assertFalse(self.out.exists())

    def test_reject_no_reduction(self):
        with self.assertRaisesRegex(ValueError, 'page count'):
            self.build(alpha=10000)
        self.assertFalse(self.out.exists())


if __name__ == '__main__':
    unittest.main()
