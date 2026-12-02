"""Both engines must return exactly what the brute-force oracle returns.

Crash and late-end rates are turned up so the timeout, force-seal and patch
paths are exercised at small scale.   Run:  python -m unittest discover tests
"""
import os
import random
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from talash import lake as lake_mod                      # noqa: E402
from talash.baseline import Baseline                     # noqa: E402
from talash.gen import MODELS, PROJECTS, TAGS, Oracle, generate  # noqa: E402
from talash.lake import Lake                             # noqa: E402

PREDS = [{}, {"type": "llm"}, {"status": "error"}, {"status": "open"},
         {"status": "error", "type": "tool"}, {"model": "tiny-rare"},
         {"status": "success", "env": "staging"}, {"tag": "vip"},
         {"tag": "beta", "status": "error"}, {"model": "nope"}]


class Equivalence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="talash-test-")
        lake_mod.SEG_RUNS = 256   # many small segments
        cls.events, cls.info = generate(250, seed=3, p_crash=0.06, p_late=0.06)
        cls.oracle = Oracle(cls.events)
        cls.lake = Lake(os.path.join(cls.tmp, "lake"))
        cls.base = Baseline(os.path.join(cls.tmp, "base"))
        half = len(cls.events) // 2
        for ev in cls.events[:half]:
            cls.lake.ingest(ev)
        cls.mid = cls._snapshot_checks()          # lake must be correct mid-stream too
        for ev in cls.events[half:]:
            cls.lake.ingest(ev)
        for ev in cls.events:
            cls.base.ingest(ev)
        cls.lake.finish()
        cls.base.finish()

    @classmethod
    def _snapshot_checks(cls):
        """Query the lake while half the stream is still unseen (open runs, unsealed buffer)."""
        o = Oracle(cls.events[:len(cls.events) // 2])
        bad = []
        for p in PROJECTS:
            for pr in PREDS:
                for idx in (True, False):
                    if cls.lake.filter(p, pr, 20, use_index=idx) != o.filter(p, pr, 20):
                        bad.append((p, pr, idx))
                if cls.lake.agg(p, pr) != o.agg(p, pr):
                    bad.append((p, pr, "agg"))
        for tid in list(o.by_trace)[::7]:
            if cls.lake.trace(tid, payload=True) != o.trace(tid, payload=True):
                bad.append(tid)
        return bad

    @classmethod
    def tearDownClass(cls):
        cls.lake.close()
        cls.base.close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_paths_exercised(self):
        self.assertGreater(len(self.lake.segs), 10)
        self.assertTrue(self.lake.patches, "no late-end patches were created")
        self.assertTrue(any(t for t in self.lake.open_traces), "no runs left open")

    def test_mid_stream(self):
        self.assertEqual(self.mid, [])

    def test_filter_and_agg(self):
        for p in PROJECTS:
            for pr in PREDS:
                want = self.oracle.filter(p, pr, 20)
                self.assertEqual(self.lake.filter(p, pr, 20), want, (p, pr))
                self.assertEqual(self.lake.filter(p, pr, 20, use_index=False), want, (p, pr))
                self.assertEqual(self.base.filter(p, pr, 20), want, (p, pr))
                a = self.oracle.agg(p, pr)
                self.assertEqual(self.lake.agg(p, pr), a, (p, pr))
                self.assertEqual(self.lake.agg(p, pr, use_index=False), a, (p, pr))
                self.assertEqual(self.base.agg(p, pr), a, (p, pr))

    def test_customer(self):
        rng = random.Random(1)
        for r in rng.sample(list(self.oracle.runs.values()), 60):
            pr = {"customer": r["customer"]}
            want = self.oracle.filter(r["project"], pr, 20)
            self.assertEqual(self.lake.filter(r["project"], pr, 20), want)
            self.assertEqual(self.base.filter(r["project"], pr, 20), want)

    def test_trace(self):
        for tid in self.oracle.by_trace:
            want = self.oracle.trace(tid, payload=True)
            self.assertEqual(self.lake.trace(tid, payload=True), want, tid)
            self.assertEqual(self.base.trace(tid, payload=True), want, tid)

    def test_search(self):
        terms = self.info["needles"] + self.info["vocab"][:5] + self.info["vocab"][3000:3030] + ["absent"]
        want = self.oracle.search(terms)
        for t in terms:
            self.assertEqual(self.lake.search(t), want[t], t)
            self.assertEqual(self.base.search(t), want[t], t)

    def test_feedback(self):
        seen = 0
        for p in PROJECTS:
            for mx in (0.0, 1.0):
                want = self.oracle.feedback(p, "user_score", mx, 20)
                seen += len(want)
                self.assertEqual(self.lake.feedback(p, "user_score", mx, 20), want, (p, mx))
        self.assertGreater(seen, 0)


if __name__ == "__main__":
    unittest.main()
