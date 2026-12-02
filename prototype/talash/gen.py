"""Synthetic agent traces, plus a brute-force oracle used to check both engines.

Shape: a thread is a conversation of 1-5 turns. Each turn is one trace: a root
run, then alternating LLM and tool runs. Every LLM run's input is the whole
thread history so far, which is what makes raw trace payloads grow
quadratically. Runs emit a start event and (usually) a later end event.
"""
import random
from collections import defaultdict
from itertools import accumulate

from .common import tokens

EPOCH = 1_790_000_000_000
PROJECTS = ["proj-%s" % c for c in "abcdefgh"]
PROJECT_W = [40, 20, 15, 10, 6, 4, 3, 2]
MODELS = ["fable-5", "opus-5", "sonnet-5", "haiku-5", "kimi-k3", "tiny-rare"]
MODEL_W = [30, 25, 25, 15, 4, 1]
PRICE = dict(zip(MODELS, [15e-6, 10e-6, 3e-6, 1e-6, 0.6e-6, 0.1e-6]))
ENVS = ["prod", "staging", "dev"]
ENV_W = [85, 10, 5]
TAGS = ["beta", "canary", "internal", "vip", "batch", "eval", "retry", "mobile"]
TOOLS = ["read_file", "shell", "search", "grep", "write_file", "http_get",
         "sql", "browser", "lint", "test", "git", "plan"]
N_NEEDLES = 40


def _vocab(rng, n):
    cons, vow, out = "bcdfghjklmnprstvz", "aeiou", set()
    while len(out) < n:
        out.add("".join(rng.choice(cons) + rng.choice(vow) for _ in range(rng.randint(2, 4))))
    v = sorted(out)
    rng.shuffle(v)
    return v


def generate(n_threads, seed=7, span_ms=86_400_000, n_customers=2000,
             p_crash=0.004, p_late=0.003):
    """Return (events sorted by arrival time, info)."""
    rng = random.Random(seed)
    vocab = _vocab(rng, 20000)
    cw = list(accumulate(1.0 / (r + 2.7) ** 1.05 for r in range(len(vocab))))
    needles = ["needle%03d" % i for i in range(N_NEEDLES)]
    ctr = [0]
    events = []

    def mkid(t):
        ctr[0] += 1
        return ((EPOCH + t) << 22) | (ctr[0] & 0x3FFFFF)

    def words(n):
        s = " ".join(rng.choices(vocab, cum_weights=cw, k=n))
        if rng.random() < 0.005:
            s += " " + rng.choice(needles)
        return s

    system = {p: "system: " + words(300) for p in PROJECTS}

    for _ in range(n_threads):
        proj = rng.choices(PROJECTS, PROJECT_W)[0]
        cust = "cust_%05d" % int(n_customers * rng.random() ** 2)
        model = rng.choices(MODELS, MODEL_W)[0]
        env = rng.choices(ENVS, ENV_W)[0]
        tags = rng.sample(TAGS, rng.choice([0, 0, 1, 1, 2]))
        t = rng.randrange(span_ms)
        thread_id = mkid(t)
        hist = [system[proj]]
        hist_chars = len(hist[0])
        base = dict(thread_id=thread_id, project=proj)

        def start(run_id, trace_id, parent, typ, name, mdl, inputs, ts):
            events.append(dict(base, k="s", ts=EPOCH + ts, run_id=run_id, trace_id=trace_id,
                               parent_id=parent, type=typ, name=name, model=mdl, env=env,
                               customer=cust, tags=tags, inputs=inputs))

        def end(run_id, trace_id, status, ntok, mdl, outputs, ts):
            events.append(dict(base, k="e", ts=EPOCH + ts, run_id=run_id, trace_id=trace_id,
                               status=status, tokens=ntok, cost=ntok * PRICE.get(mdl, 0.0),
                               outputs=outputs))

        crashed = False
        for turn in range(rng.choice([1, 2, 2, 3, 3, 4, 5])):
            if turn:
                t += rng.randrange(10_000, 600_000)
            root = mkid(t)
            user = "user: " + words(rng.randint(15, 60))
            hist.append(user)
            hist_chars += len(user)
            start(root, root, 0, "chain", "agent", model, [user], t)
            t += 5
            steps = rng.randint(2, 12)
            crash_at = rng.randrange(steps) if rng.random() < p_crash else -1
            total = 0
            out = ""
            for s in range(steps):
                m = model if rng.random() < 0.9 else rng.choices(MODELS, MODEL_W)[0]
                rid = mkid(t)
                start(rid, root, root, "llm", "chat", m, list(hist), t)
                if s == crash_at:
                    crashed = True
                    break
                t += int(rng.lognormvariate(7.3, 0.7))
                out = "assistant: " + words(rng.randint(20, 90))
                ntok = (hist_chars + len(out)) // 5
                end(rid, root, "error" if rng.random() < 0.01 else "success", ntok, m, [out], t)
                hist.append(out)
                hist_chars += len(out)
                total += ntok
                if s < steps - 1:
                    tool = rng.choice(TOOLS)
                    t += 3
                    tid = mkid(t)
                    start(tid, root, root, "tool", tool, "", ["args: %s %s" % (tool, words(rng.randint(3, 10)))], t)
                    t += int(rng.lognormvariate(6.0, 1.2)) + 20
                    res = "tool[%s]: %s" % (tool, words(rng.randint(60, 260)))
                    end(tid, root, "error" if rng.random() < 0.04 else "success", 0, "", [res], t)
                    hist.append(res)
                    hist_chars += len(res)
                    t += 3
            if crashed:
                break
            t += 5
            late = 7_200_000 if rng.random() < p_late else 0
            end(root, root, "error" if rng.random() < 0.03 else "success", total, model, [out], t + late)
            if rng.random() < 0.08:
                events.append(dict(k="f", ts=EPOCH + t + rng.randrange(60_000, 3_600_000),
                                   trace_id=root, project=proj, key="user_score",
                                   score=1.0 if rng.random() < 0.7 else 0.0))

    events.sort(key=lambda e: e["ts"])
    return events, dict(vocab=vocab, needles=needles)


class Oracle:
    """Brute-force reference answers computed straight from the event list."""

    def __init__(self, events):
        self.runs = {}
        self.fb = []
        for ev in events:
            k = ev["k"]
            if k == "s":
                self.runs[ev["run_id"]] = dict(ev, status="open", tokens=0, outputs=[])
            elif k == "e":
                self.runs[ev["run_id"]].update(status=ev["status"], tokens=ev["tokens"],
                                               outputs=ev["outputs"])
            else:
                self.fb.append(ev)
        self.by_proj = defaultdict(list)
        self.by_trace = defaultdict(list)
        for rid in sorted(self.runs, reverse=True):
            r = self.runs[rid]
            self.by_proj[r["project"]].append(r)
            self.by_trace[r["trace_id"]].append(r)

    @staticmethod
    def _ok(r, preds):
        for c, v in preds.items():
            if c == "tag":
                if v not in r["tags"]:
                    return False
            elif r[c] != v:
                return False
        return True

    def filter(self, project, preds, k=50):
        out = []
        for r in self.by_proj[project]:
            if self._ok(r, preds):
                out.append(r["run_id"])
                if len(out) == k:
                    break
        return out

    def agg(self, project, preds):
        hits = [r for r in self.by_proj[project] if self._ok(r, preds)]
        return len(hits), sum(r["tokens"] for r in hits)

    def trace(self, tid, payload=False):
        rs = self.by_trace[tid]
        rows = sorted((r["run_id"], r["parent_id"], r["status"], r["tokens"]) for r in rs)
        nchars = sum(len(m) for r in rs for m in r["inputs"] + r["outputs"]) if payload else 0
        return rows, nchars

    def feedback(self, project, key, max_score, k=50):
        hits = sorted((f["trace_id"] for f in self.fb
                       if f["project"] == project and f["key"] == key and f["score"] <= max_score),
                      reverse=True)[:k]
        return [(t, self.runs[t]["status"]) for t in hits]

    def search(self, terms):
        """term -> set of thread ids whose payloads contain it. Tokenises each distinct message once."""
        terms = set(terms)
        hit = {}  # id(message) -> matching query terms
        out = {t: set() for t in terms}
        for r in self.runs.values():
            for m in r["inputs"] + r["outputs"]:
                h = hit.get(id(m))
                if h is None:
                    h = hit[id(m)] = tokens(m) & terms
                for t in h:
                    out[t].add(r["thread_id"])
        return out
