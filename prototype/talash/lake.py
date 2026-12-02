"""The proposed design.

* Messages are stored once, keyed by content hash; runs hold message ids.
* Start/end events merge in a mutable open-run table. A trace is written to
  columnar storage once, when its root closes (or it times out), so sealed
  segments hold one row per run and a whole trace sits in one contiguous range.
* Each segment carries bitmaps per column value and a trace directory.
* An in-memory summary maps (project, column, value) -> segments containing it.
* Feedback lives in a separate signals table and never rewrites a run.
* Full-text search indexes distinct messages, not run payloads.

Not built: write-ahead log, replication, cold tier, compaction (which would
fold patches back into segments), phrase queries.
"""
import hashlib
import heapq
import os
import pickle
import zlib
from array import array
from bisect import bisect_left
from collections import defaultdict

from .common import (OPEN, STATUS, STATUS_NAME, TYPES, Mapped, Seg, Stats, bits,
                     tokens, write_seg)

COLS = [("run_id", "Q"), ("trace_id", "Q"), ("thread_id", "Q"), ("parent_id", "Q"),
        ("start", "Q"), ("end", "Q"), ("project", "H"), ("type", "B"), ("name", "H"),
        ("model", "B"), ("env", "B"), ("customer", "I"), ("tags", "B"), ("status", "B"),
        ("tokens", "I"), ("cost", "f")]
ROW = 69                      # bytes per core row
BM_COLS = ("type", "model", "env", "status", "customer")
SEG_RUNS = 2048               # seal a segment once this many finished runs are buffered
TIMEOUT = 30 * 60 * 1000      # force-seal a trace after this long without an event
FTS_CHUNK = 16384             # messages per full-text index chunk


class MessageStore:
    """Content-addressed message bodies plus an inverted index over distinct messages."""

    def __init__(self, path):
        self.path = path
        self.dat = open(os.path.join(path, "msg.dat"), "wb")
        self.off = array("Q", [0])
        self.thread = array("Q")   # first thread that used each message
        self.multi = {}            # msg id -> other threads sharing it (e.g. a system prompt)
        self.by_hash = {}
        self.cur = defaultdict(lambda: array("I"))
        self.cur_n = 0
        self.chunks = []           # (term -> (offset, count), Mapped postings file)
        self._m = None
        self._mapped = 0

    def put(self, text, thread_id):
        raw = text.encode()
        h = hashlib.blake2b(raw, digest_size=16).digest()
        i = self.by_hash.get(h)
        if i is not None:
            if self.thread[i] != thread_id:
                s = self.multi.get(i)
                if s is None:
                    self.multi[i] = {thread_id}
                else:
                    s.add(thread_id)
            return i
        i = self.by_hash[h] = len(self.thread)
        z = zlib.compress(raw, 1)
        self.dat.write(z)
        self.off.append(self.off[-1] + len(z))
        self.thread.append(thread_id)
        cur = self.cur
        for t in tokens(text):
            cur[t].append(i)
        self.cur_n += 1
        if self.cur_n >= FTS_CHUNK:
            self.flush_fts()
        return i

    def flush_fts(self):
        if not self.cur:
            return
        n = len(self.chunks)
        d = {}
        p = os.path.join(self.path, "fts-%04d.post" % n)
        with open(p, "wb") as f:
            for t in sorted(self.cur):
                a = self.cur[t]
                d[t] = (f.tell(), len(a))
                f.write(a.tobytes())
        with open(os.path.join(self.path, "fts-%04d.dict" % n), "wb") as f:
            pickle.dump(d, f, 5)
        self.chunks.append((d, Mapped(p)))
        self.cur = defaultdict(lambda: array("I"))
        self.cur_n = 0

    def get(self, i, st=None):
        a, b = self.off[i], self.off[i + 1]
        if b > self._mapped:
            self.dat.flush()
            if self._m:
                self._m.close()
            self._m = Mapped(os.path.join(self.path, "msg.dat"))
            self._mapped = len(self._m.mm)
        if st:
            st.bytes += b - a
        return zlib.decompress(self._m.mv[a:b]).decode()

    def search(self, term, st):
        out = set()
        thread, multi = self.thread, self.multi

        def add(ids):
            st.postings += len(ids)
            for i in ids:
                out.add(thread[i])
                if i in multi:
                    out.update(multi[i])

        for d, m in self.chunks:
            hit = d.get(term)
            if hit:
                off, n = hit
                st.bytes += 4 * n
                ids = m.mv[off:off + 4 * n].cast("I")
                add(ids)
                ids.release()
        if term in self.cur:
            add(self.cur[term])
        return out

    def close(self):
        self.dat.close()
        if self._m:
            self._m.close()
        for _, m in self.chunks:
            m.close()


class Lake:
    def __init__(self, path):
        os.makedirs(path, exist_ok=True)
        self.path = path
        self.msgs = MessageStore(path)
        self.dicts = {k: {} for k in ("project", "name", "model", "env", "customer", "tag")}
        self.open_runs = {}      # run_id -> row dict, still awaiting its end event
        self.open_traces = {}    # trace_id -> [last_event_ts, rows, n_open, root_closed]
        self.buf = []            # finished rows awaiting a seal
        self.buf_traces = defaultdict(list)
        self.buf_open = {}       # run_id -> row: force-expired while open, not yet sealed
        self.segs = []
        self.pseg = defaultdict(int)     # project -> bitset of segments containing it
        self.summary = defaultdict(int)  # (project, col, value) -> bitset of segments
        self.sealed_open = {}    # run_id -> (segment ordinal, row) for runs sealed while open
        self.patches = {}        # segment ordinal -> {row: late end fields}
        self.signals = defaultdict(list)  # (project, key) -> [(trace_id, score)]
        self._sig_sorted = set()
        self.n = 0

    # ---------------------------------------------------------------- ingest

    def _enc(self, name, value):
        d = self.dicts[name]
        i = d.get(value)
        if i is None:
            i = d[value] = len(d)
        return i

    def ingest(self, ev):
        k = ev["k"]
        if k == "s":
            th = ev["thread_id"]
            put = self.msgs.put
            mask = 0
            for t in ev["tags"]:
                mask |= 1 << self._enc("tag", t)
            row = dict(run_id=ev["run_id"], trace_id=ev["trace_id"], thread_id=th,
                       parent_id=ev["parent_id"], start=ev["ts"], end=0,
                       project=self._enc("project", ev["project"]), type=TYPES[ev["type"]],
                       name=self._enc("name", ev["name"]), model=self._enc("model", ev["model"]),
                       env=self._enc("env", ev["env"]), customer=self._enc("customer", ev["customer"]),
                       tags=mask, status=OPEN, tokens=0, cost=0.0,
                       **{"in": [put(m, th) for m in ev["inputs"]], "out": []})
            self.open_runs[row["run_id"]] = row
            t = self.open_traces.get(row["trace_id"])
            if t is None:
                t = self.open_traces[row["trace_id"]] = [0, [], 0, False]
            t[0] = ev["ts"]
            t[1].append(row)
            t[2] += 1
        elif k == "e":
            fields = dict(end=ev["ts"], status=STATUS[ev["status"]], tokens=ev["tokens"],
                          cost=ev["cost"],
                          out=[self.msgs.put(m, ev["thread_id"]) for m in ev["outputs"]])
            row = self.open_runs.pop(ev["run_id"], None)
            if row is None:
                self._late_end(ev["run_id"], fields)
            else:
                row.update(fields)
                tid = row["trace_id"]
                t = self.open_traces[tid]
                t[0] = ev["ts"]
                t[2] -= 1
                if row["parent_id"] == 0:
                    t[3] = True
                if t[2] == 0 and t[3]:
                    del self.open_traces[tid]
                    self._to_buf(tid, t[1])
        else:
            self.signals[(self._enc("project", ev["project"]), ev["key"])].append(
                (ev["trace_id"], ev["score"]))
            self._sig_sorted.discard((self.dicts["project"][ev["project"]], ev["key"]))
        self.n += 1
        if self.n % 2000 == 0:
            self._expire(ev["ts"])

    def _to_buf(self, tid, rows):
        self.buf.extend(rows)
        self.buf_traces[tid].extend(rows)
        if len(self.buf) >= SEG_RUNS:
            self._seal()

    def _expire(self, now):
        """Traces silent for TIMEOUT are sealed as they stand; a later end event becomes a patch."""
        dead = [tid for tid, t in self.open_traces.items() if t[0] < now - TIMEOUT]
        for tid in dead:
            rows = self.open_traces.pop(tid)[1]
            for r in rows:
                if self.open_runs.pop(r["run_id"], None) is not None:
                    self.buf_open[r["run_id"]] = r
            self._to_buf(tid, rows)

    def _late_end(self, run_id, fields):
        row = self.buf_open.pop(run_id, None)
        if row is not None:           # expired but not sealed yet: fix in place
            row.update(fields)
            return
        loc = self.sealed_open.pop(run_id, None)
        if loc is None:
            return                    # end event for a run we never saw
        ordn, i = loc
        self.patches.setdefault(ordn, {})[i] = fields
        p = self.segs[ordn].col("project")[i]
        self.summary[(p, "status", fields["status"])] |= 1 << ordn

    def _seal(self):
        rows = self.buf
        if not rows:
            return
        rows.sort(key=lambda r: (r["project"], r["trace_id"], r["run_id"]))
        n, ordn = len(rows), len(self.segs)
        cols = {name: array(tc, [r[name] for r in rows]) for name, tc in COLS}
        for side in ("in", "out"):
            off, ids = array("I", [0]), array("I")
            for r in rows:
                ids.extend(r[side])
                off.append(len(ids))
            cols[side + "_off"], cols[side + "_ids"] = off, ids

        bm = {}
        nb = (n + 7) // 8

        def setbit(key, i):
            ba = bm.get(key)
            if ba is None:
                ba = bm[key] = bytearray(nb)
            ba[i >> 3] |= 1 << (i & 7)

        pz, tdir = {}, []
        for i, r in enumerate(rows):
            for c in BM_COLS:
                setbit((c, r[c]), i)
            t, b = r["tags"], 0
            while t:
                if t & 1:
                    setbit(("tag", b), i)
                t >>= 1
                b += 1
            z = pz.get(r["project"])
            if z is None:
                pz[r["project"]] = [i, i + 1, r["run_id"], r["run_id"]]
            else:
                z[1] = i + 1
                z[2] = min(z[2], r["run_id"])
                z[3] = max(z[3], r["run_id"])
            if tdir and tdir[-1][0] == r["trace_id"]:
                tdir[-1][2] += 1
            else:
                tdir.append([r["trace_id"], i, 1])
        bitmaps = {k: int.from_bytes(v, "little") for k, v in bm.items()}
        tdir.sort()
        cols["dir_tid"] = array("Q", [d[0] for d in tdir])
        cols["dir_row"] = array("I", [d[1] for d in tdir])
        cols["dir_cnt"] = array("I", [d[2] for d in tdir])

        path = os.path.join(self.path, "seg-%06d.bin" % ordn)
        write_seg(path, cols, dict(n=n, bitmaps=bitmaps, pz=pz,
                                   min_tid=tdir[0][0], max_tid=tdir[-1][0]))
        self.segs.append(Seg(path))

        for p, (a, b, _, _) in pz.items():
            self.pseg[p] |= 1 << ordn
            mask = ((1 << (b - a)) - 1) << a
            for (c, v), bits_ in bitmaps.items():
                if bits_ & mask:
                    self.summary[(p, c, v)] |= 1 << ordn
        for i, r in enumerate(rows):
            if r["status"] == OPEN:
                self.sealed_open[r["run_id"]] = (ordn, i)
        self.buf = []
        self.buf_traces = defaultdict(list)
        self.buf_open = {}

    def finish(self):
        self._seal()
        self.msgs.flush_fts()
        self.msgs.dat.flush()

    def close(self):
        for s in self.segs:
            s.close()
        self.msgs.close()

    # ----------------------------------------------------------------- query

    def _encode(self, project, preds):
        p = self.dicts["project"].get(project)
        if p is None:
            return None
        out = []
        for c, v in preds.items():
            e = STATUS.get(v) if c == "status" else TYPES.get(v) if c == "type" else self.dicts[c].get(v)
            if e is None:
                return None
            out.append((c, e))
        return p, out

    @staticmethod
    def _ok(r, p, preds):
        if r["project"] != p:
            return False
        for c, e in preds:
            if c == "tag":
                if not (r["tags"] >> e) & 1:
                    return False
            elif r[c] != e:
                return False
        return True

    def _live(self):
        yield from self.buf
        for t in self.open_traces.values():
            yield from t[1]

    def _seg_rows(self, ordn, seg, p, preds, use_index, st):
        """Rows of one segment matching the predicates."""
        a, b = seg.f["pz"][p][:2]
        pt = self.patches.get(ordn)
        st.segs += 1
        if use_index:
            bmaps = seg.f["bitmaps"]
            bm = ((1 << (b - a)) - 1) << a
            for c, e in preds:
                bm &= bmaps.get((c, e), 0)
            if pt:
                for i, f in pt.items():   # late-ended rows: re-evaluate with patched status
                    if a <= i < b:
                        ok = all(((seg.col("tags")[i] >> e) & 1) if c == "tag"
                                 else (f["status"] if c == "status" else seg.col(c)[i]) == e
                                 for c, e in preds)
                        bm = bm | (1 << i) if ok else bm & ~(1 << i)
            n = bm.bit_count()
            st.rows += n
            st.bytes += n * 8
            return bits(bm)
        st.rows += b - a
        st.bytes += (b - a) * sum(1 if c in ("type", "model", "env", "status", "tag") else 4 for c, _ in preds)
        cs = [(c, e, seg.col("tags" if c == "tag" else c)) for c, e in preds]
        out = []
        for i in range(a, b):
            for c, e, col in cs:
                if c == "tag":
                    if not (col[i] >> e) & 1:
                        break
                elif (pt[i]["status"] if (pt and c == "status" and i in pt) else col[i]) != e:
                    break
            else:
                out.append(i)
        return out

    def _candidates(self, p, preds, use_index):
        cand = self.pseg.get(p, 0)
        if use_index:
            for c, e in preds:
                cand &= self.summary.get((p, c, e), 0)
        return [(self.segs[i].f["pz"][p][3], i) for i in bits(cand)]

    def filter(self, project, preds, k=50, use_index=True, st=None):
        """Newest k run ids in a project matching all predicates."""
        st = st or Stats()
        enc = self._encode(project, preds)
        if enc is None:
            return []
        p, preds = enc
        heap = [r["run_id"] for r in self._live() if self._ok(r, p, preds)]
        heap = heapq.nlargest(k, heap)
        heapq.heapify(heap)
        for max_run, ordn in sorted(self._candidates(p, preds, use_index), reverse=True):
            if len(heap) == k and max_run < heap[0]:
                break
            seg = self.segs[ordn]
            rid = seg.col("run_id")
            for i in self._seg_rows(ordn, seg, p, preds, use_index, st):
                if len(heap) < k:
                    heapq.heappush(heap, rid[i])
                elif rid[i] > heap[0]:
                    heapq.heappushpop(heap, rid[i])
        return sorted(heap, reverse=True)

    def agg(self, project, preds, use_index=True, st=None):
        """(count, total tokens) for a project and predicates over all time."""
        st = st or Stats()
        enc = self._encode(project, preds)
        if enc is None:
            return 0, 0
        p, preds = enc
        n = tok = 0
        for r in self._live():
            if self._ok(r, p, preds):
                n += 1
                tok += r["tokens"]
        for _, ordn in self._candidates(p, preds, use_index):
            seg = self.segs[ordn]
            tk = seg.col("tokens")
            pt = self.patches.get(ordn) or {}
            for i in self._seg_rows(ordn, seg, p, preds, use_index, st):
                n += 1
                tok += pt[i]["tokens"] if i in pt else tk[i]
        return n, tok

    def _locate(self, tid):
        for ordn, seg in enumerate(self.segs):
            f = seg.f
            if f["min_tid"] <= tid <= f["max_tid"]:
                dt = seg.col("dir_tid")
                i = bisect_left(dt, tid)
                if i < len(dt) and dt[i] == tid:
                    yield ordn, seg, seg.col("dir_row")[i], seg.col("dir_cnt")[i]

    def trace(self, tid, payload=False, st=None):
        """All runs of a trace as (run_id, parent_id, status, tokens); optionally load payloads."""
        st = st or Stats()
        rows, refs = [], []
        for ordn, seg, a, n in self._locate(tid):
            st.segs += 1
            st.rows += n
            st.bytes += n * ROW
            rid, par, sta, tok = (seg.col(c) for c in ("run_id", "parent_id", "status", "tokens"))
            pt = self.patches.get(ordn) or {}
            for i in range(a, a + n):
                f = pt.get(i)
                rows.append((rid[i], par[i], STATUS_NAME[f["status"] if f else sta[i]],
                             f["tokens"] if f else tok[i]))
                if payload:
                    io, ii = seg.col("in_off"), seg.col("in_ids")
                    refs.extend(ii[io[i]:io[i + 1]])
                    st.bytes += 4 * (io[i + 1] - io[i])
                    if f:
                        refs.extend(f["out"])
                    else:
                        oo, oi = seg.col("out_off"), seg.col("out_ids")
                        refs.extend(oi[oo[i]:oo[i + 1]])
        live = list(self.buf_traces.get(tid, ()))
        if tid in self.open_traces:
            live += self.open_traces[tid][1]
        for r in live:
            rows.append((r["run_id"], r["parent_id"], STATUS_NAME[r["status"]], r["tokens"]))
            if payload:
                refs.extend(r["in"])
                refs.extend(r["out"])
        nchars = 0
        if payload:
            size = {m: len(self.msgs.get(m, st)) for m in set(refs)}  # each message fetched once
            nchars = sum(size[m] for m in refs)
        return sorted(rows), nchars

    def search(self, term, st=None):
        """Thread ids whose messages contain the term."""
        return self.msgs.search(term, st or Stats())

    def feedback(self, project, key, max_score, k=50, st=None):
        """Newest k traces with a feedback score at or below max_score, joined to root status."""
        st = st or Stats()
        p = self.dicts["project"].get(project)
        sk = (p, key)
        lst = self.signals.get(sk)
        if not lst:
            return []
        if sk not in self._sig_sorted:
            lst.sort(reverse=True)
            self._sig_sorted.add(sk)
        out = []
        for tid, score in lst:
            if score > max_score:
                continue
            status = None
            for ordn, seg, a, n in self._locate(tid):
                rid = seg.col("run_id")
                for i in range(a, a + n):
                    if rid[i] == tid:
                        f = (self.patches.get(ordn) or {}).get(i)
                        status = f["status"] if f else seg.col("status")[i]
                        st.segs += 1
                        st.rows += 1
            if status is None:
                live = self.buf_traces.get(tid) or (self.open_traces.get(tid) or [0, []])[1]
                status = next(r["status"] for r in live if r["run_id"] == tid)
            out.append((tid, STATUS_NAME[status]))
            if len(out) == k:
                break
        return out

    def sizes(self):
        sz = lambda pre, suf="": sum(os.path.getsize(os.path.join(self.path, f))
                                     for f in os.listdir(self.path)
                                     if f.startswith(pre) and f.endswith(suf))
        return dict(core=sz("seg-"), payload=sz("msg.dat") + 8 * sum(len(s) for s in self.msgs.multi.values()),
                    fts=sz("fts-"), messages=len(self.msgs.thread))
