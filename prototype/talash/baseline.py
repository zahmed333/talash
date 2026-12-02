"""Comparison point: a plain event log.

This is NOT SmithDB. It is the simplest layout the posts describe as the
starting problem: each run is several event rows (start, end) written in
arrival order to immutable segments, merged by run id at query time, with each
event's full payload stored as it arrived. To keep the comparison from being a
strawman it gets: per-project row lists (as if partitioned by project),
per-project zone maps for early stop, a sorted trace index per segment, late
materialisation of payloads, and an inverted index per segment.

Queries need finish() to have been called (there is no live read path here).
"""
import heapq
import json
import os
import pickle
import zlib
from array import array
from bisect import bisect_left
from collections import defaultdict

from .common import OPEN, STATUS, STATUS_NAME, TOKEN, TYPES, Mapped, Seg, Stats, write_seg

COLS = [("kind", "B"), ("run_id", "Q"), ("trace_id", "Q"), ("thread_id", "Q"),
        ("parent_id", "Q"), ("ts", "Q"), ("project", "H"), ("type", "B"), ("name", "H"),
        ("model", "B"), ("env", "B"), ("customer", "I"), ("tags", "B"), ("status", "B"),
        ("tokens", "I"), ("cost", "f"), ("pay_off", "Q"), ("pay_len", "I")]
ROW = 74
SEG_EVENTS = 4096   # two events per run, so the same runs-per-segment as the lake


class Baseline:
    def __init__(self, path):
        os.makedirs(path, exist_ok=True)
        self.path = path
        self.pay = open(os.path.join(path, "payload.dat"), "wb")
        self.pay_off = 0
        self.dicts = {k: {} for k in ("project", "name", "model", "env", "customer", "tag")}
        self.buf, self.buf_tok = [], []
        self.segs, self.fts = [], []
        self._pm = None

    def _enc(self, name, value):
        d = self.dicts[name]
        i = d.get(value)
        if i is None:
            i = d[value] = len(d)
        return i

    def ingest(self, ev):
        k = ev["k"]
        if k == "f":
            return
        msgs = ev["inputs"] if k == "s" else ev["outputs"]
        z = zlib.compress(json.dumps(msgs).encode(), 1)
        self.pay.write(z)
        off, self.pay_off = self.pay_off, self.pay_off + len(z)
        p = self._enc("project", ev["project"])
        if k == "s":
            mask = 0
            for t in ev["tags"]:
                mask |= 1 << self._enc("tag", t)
            row = (0, ev["run_id"], ev["trace_id"], ev["thread_id"], ev["parent_id"], ev["ts"], p,
                   TYPES[ev["type"]], self._enc("name", ev["name"]), self._enc("model", ev["model"]),
                   self._enc("env", ev["env"]), self._enc("customer", ev["customer"]), mask,
                   OPEN, 0, 0.0, off, len(z))
        else:
            row = (1, ev["run_id"], ev["trace_id"], ev["thread_id"], 0, ev["ts"], p,
                   0, 0, 0, 0, 0, 0, STATUS[ev["status"]], ev["tokens"], ev["cost"], off, len(z))
        self.buf.append(row)
        self.buf_tok.append(set(TOKEN.findall(" ".join(msgs).lower())))
        if len(self.buf) >= SEG_EVENTS:
            self._seal()

    def _seal(self):
        rows = self.buf
        if not rows:
            return
        ordn = len(self.segs)
        cols = {name: array(tc, [r[j] for r in rows]) for j, (name, tc) in enumerate(COLS)}
        prow, pz = defaultdict(lambda: array("I")), {}
        for i, r in enumerate(rows):
            prow[r[6]].append(i)
            if r[0] == 0:
                z = pz.get(r[6])
                if z is None:
                    pz[r[6]] = [r[1], r[1]]
                else:
                    z[0] = min(z[0], r[1])
                    z[1] = max(z[1], r[1])
        tix = sorted((r[2], i) for i, r in enumerate(rows))
        cols["tix_tid"] = array("Q", [t for t, _ in tix])
        cols["tix_row"] = array("I", [i for _, i in tix])
        path = os.path.join(self.path, "seg-%06d.bin" % ordn)
        write_seg(path, cols, dict(n=len(rows), prow=dict(prow), pz=pz,
                                   min_tid=tix[0][0], max_tid=tix[-1][0]))
        self.segs.append(Seg(path))

        post = defaultdict(lambda: array("I"))
        for i, toks in enumerate(self.buf_tok):
            for t in toks:
                post[t].append(i)
        d = {}
        p = os.path.join(self.path, "fts-%06d.post" % ordn)
        with open(p, "wb") as f:
            for t in sorted(post):
                a = post[t]
                d[t] = (f.tell(), len(a))
                f.write(a.tobytes())
        with open(os.path.join(self.path, "fts-%06d.dict" % ordn), "wb") as f:
            pickle.dump(d, f, 5)
        self.fts.append((d, Mapped(p)))
        self.buf, self.buf_tok = [], []

    def finish(self):
        self._seal()
        self.pay.flush()
        self._pm = Mapped(os.path.join(self.path, "payload.dat"))

    def close(self):
        for s in self.segs:
            s.close()
        for _, m in self.fts:
            m.close()
        if self._pm:
            self._pm.close()
        self.pay.close()

    # ----------------------------------------------------------------- query

    def _encode(self, project, preds):
        p = self.dicts["project"].get(project)
        if p is None:
            return None
        sp, status = [], None
        for c, v in preds.items():
            if c == "status":
                status = STATUS[v]
                continue
            e = TYPES.get(v) if c == "type" else self.dicts[c].get(v)
            if e is None:
                return None
            sp.append((c, e))
        return p, sp, status

    def _walk(self, project, preds, st, k=None):
        """Newest-first merge of start and end rows. Yields (run_id, tokens) for matching runs.

        End rows are met before their start rows, so they wait in `pend` until the
        start row (which carries most filterable fields) turns up in an older segment.
        """
        enc = self._encode(project, preds)
        if enc is None:
            return
        p, sp, want = enc
        pend = {}
        heap = k  # a list when top-k early stop applies
        for seg in reversed(self.segs):
            rows = seg.f["prow"].get(p)
            if rows is None:
                continue
            z = seg.f["pz"].get(p)
            if heap is not None and z and len(heap[0]) == heap[1] and z[1] < heap[0][0]:
                return
            st.segs += 1
            st.rows += len(rows)
            st.bytes += len(rows) * (14 + sum(4 if c == "customer" else 1 for c, _ in sp))
            kind, rid, status, tok = (seg.col(c) for c in ("kind", "run_id", "status", "tokens"))
            cs = [(c, e, seg.col("tags" if c == "tag" else c)) for c, e in sp]
            for i in reversed(rows):
                if kind[i]:
                    pend[rid[i]] = (status[i], tok[i])
                    continue
                s, t = pend.pop(rid[i], (OPEN, 0))
                if want is not None and s != want:
                    continue
                for c, e, col in cs:
                    if c == "tag":
                        if not (col[i] >> e) & 1:
                            break
                    elif col[i] != e:
                        break
                else:
                    yield rid[i], t

    def filter(self, project, preds, k=50, st=None):
        st = st or Stats()
        heap = []
        for run_id, _ in self._walk(project, preds, st, k=(heap, k)):
            if len(heap) < k:
                heapq.heappush(heap, run_id)
            elif run_id > heap[0]:
                heapq.heappushpop(heap, run_id)
        return sorted(heap, reverse=True)

    def agg(self, project, preds, st=None):
        st = st or Stats()
        n = tok = 0
        for _, t in self._walk(project, preds, st):
            n += 1
            tok += t
        return n, tok

    def trace(self, tid, payload=False, st=None):
        st = st or Stats()
        recs, nchars = {}, 0
        for seg in self.segs:
            f = seg.f
            if not f["min_tid"] <= tid <= f["max_tid"]:
                continue
            tt = seg.col("tix_tid")
            i = bisect_left(tt, tid)
            if i == len(tt) or tt[i] != tid:
                continue
            st.segs += 1
            tr = seg.col("tix_row")
            kind, rid, par, status, tok, po, pl = (seg.col(c) for c in (
                "kind", "run_id", "parent_id", "status", "tokens", "pay_off", "pay_len"))
            while i < len(tt) and tt[i] == tid:
                r = tr[i]
                i += 1
                st.rows += 1
                st.bytes += ROW
                rec = recs.setdefault(rid[r], [0, OPEN, 0])
                if kind[r]:
                    rec[1], rec[2] = status[r], tok[r]
                else:
                    rec[0] = par[r]
                if payload:
                    st.bytes += pl[r]
                    blob = zlib.decompress(self._pm.mv[po[r]:po[r] + pl[r]])
                    nchars += sum(len(m) for m in json.loads(blob))
        return sorted((rid, p, STATUS_NAME[s], t) for rid, (p, s, t) in recs.items()), nchars

    def search(self, term, st=None):
        st = st or Stats()
        out = set()
        for seg, (d, m) in zip(self.segs, self.fts):
            hit = d.get(term)
            if not hit:
                continue
            off, n = hit
            st.postings += n
            st.bytes += 4 * n
            th = seg.col("thread_id")
            ids = m.mv[off:off + 4 * n].cast("I")
            for i in ids:
                out.add(th[i])
            ids.release()
        return out

    def sizes(self):
        sz = lambda pre: sum(os.path.getsize(os.path.join(self.path, f))
                             for f in os.listdir(self.path) if f.startswith(pre))
        return dict(core=sz("seg-"), payload=sz("payload.dat"), fts=sz("fts-"))
