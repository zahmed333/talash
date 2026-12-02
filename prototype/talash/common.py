"""Shared pieces: tokenizer, enums, I/O accounting, bitmap helpers, segment files."""
import mmap
import pickle
import re
import struct

TOKEN = re.compile(r"[a-z0-9_]+")

OPEN, SUCCESS, ERROR = 0, 1, 2
STATUS = {"open": OPEN, "success": SUCCESS, "error": ERROR}
STATUS_NAME = {v: k for k, v in STATUS.items()}
TYPES = {"chain": 0, "llm": 1, "tool": 2}


def tokens(text):
    return set(TOKEN.findall(text.lower()))


class Stats:
    """Runtime-independent work counters for one query."""

    __slots__ = ("segs", "rows", "bytes", "postings")

    def __init__(self):
        self.segs = 0      # segments whose row data was read
        self.rows = 0      # rows read or scanned
        self.bytes = 0     # column + payload bytes fetched
        self.postings = 0  # inverted-index entries read


def bits(bm):
    """Set bits of an int bitmap, highest first."""
    while bm:
        b = bm.bit_length() - 1
        yield b
        bm ^= 1 << b


class Mapped:
    """Read-only mmap of a whole file."""

    def __init__(self, path):
        self.fh = open(path, "rb")
        self.mm = mmap.mmap(self.fh.fileno(), 0, access=mmap.ACCESS_READ)
        self.mv = memoryview(self.mm)

    def close(self):
        self.mv.release()
        self.mm.close()
        self.fh.close()


def write_seg(path, cols, footer):
    """Columns as raw fixed-width arrays, then a pickled footer, then its length."""
    meta = {}
    with open(path, "wb") as f:
        for name, arr in cols.items():
            b = arr.tobytes()
            meta[name] = (f.tell(), len(b), arr.typecode)
            f.write(b)
        fb = pickle.dumps(dict(footer, cols=meta), protocol=5)
        f.write(fb)
        f.write(struct.pack("<Q", len(fb)))


class Seg(Mapped):
    """Immutable segment. Footer is parsed once and kept in RAM; columns are zero-copy views."""

    def __init__(self, path):
        super().__init__(path)
        n = struct.unpack("<Q", self.mm[-8:])[0]
        self.f = pickle.loads(self.mm[-8 - n:-8])
        self._c = {}

    def col(self, name):
        c = self._c.get(name)
        if c is None:
            off, ln, tc = self.f["cols"][name]
            c = self._c[name] = self.mv[off:off + ln].cast(tc)
        return c

    def close(self):
        for c in self._c.values():
            c.release()
        self._c = {}
        super().close()
