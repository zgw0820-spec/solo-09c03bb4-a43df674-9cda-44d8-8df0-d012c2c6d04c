"""Bounded-memory "latest record per key" index construction.

Compaction and the committed key/value view both need to know which record
offsets are the last one for their key.  Holding a dict of every key would
grow with the segment (keys and values are arbitrary bytes), so entries are
spilled to sorted runs and merged on disk instead.  The result is a compact
membership index of offsets only.

The index is either a bitset (dense Kafka offsets, one bit per record) or a
Python set for very sparse offsets, so a hostile header cannot force an
allocation proportional to its declared offset.
"""

import heapq
import os
import tempfile

_SPILL_CHUNK = 16 * 1024
_MAX_OPEN_RUNS = 64


class SurvivorIndex:
    """Membership test for the offsets that win the latest-per-key race."""

    __slots__ = ("_origin", "_bits", "_set")

    def __init__(self, origin, span, use_bits):
        self._origin = origin
        if use_bits:
            self._bits = bytearray((span + 7) // 8)
            self._set = None
        else:
            self._bits = None
            self._set = set()

    def add(self, offset):
        if self._bits is not None:
            i = offset - self._origin
            self._bits[i >> 3] |= 1 << (i & 7)
        else:
            self._set.add(offset)

    def __contains__(self, offset):
        if self._bits is not None:
            i = offset - self._origin
            if i < 0 or i >= len(self._bits) * 8:
                return False
            return bool(self._bits[i >> 3] & (1 << (i & 7)))
        return offset in self._set

    def __len__(self):
        if self._bits is not None:
            return sum(bin(b).count("1") for b in self._bits)
        return len(self._set)


def build_survivor_index(batches, drop_tombstoned=True):
    """Return a :class:`SurvivorIndex` for *batches*.

    For each key the highest offset wins.  When *drop_tombstoned* is true a
    tombstone at or above that offset removes the key entirely (compaction
    semantics); otherwise the tombstone itself is the surviving record
    (committed key/value view semantics).
    """
    batches = list(batches)
    if not batches:
        return SurvivorIndex(0, 0, True)

    total_records = 0
    min_base = None
    max_last = 0
    for batch in batches:
        total_records += batch.records_count
        base = batch.base_offset
        if min_base is None or base < min_base:
            min_base = base
        if batch.last_offset > max_last:
            max_last = batch.last_offset
    min_base = min_base if min_base is not None else 0
    span = max_last - min_base + 1
    # 16 bits per record of slack tolerates compacted offset gaps while
    # still keeping the bitset a small multiple of the input size.
    use_bits = span <= max(1 << 20, total_records * 16)
    index = SurvivorIndex(min_base, span, use_bits)

    runs = []
    tmpdir = tempfile.mkdtemp(prefix="wb-dedup-")
    try:
        chunk = []
        for batch in batches:
            for rec in batch.records():
                chunk.append((rec.key, rec.offset, rec.value is None))
            batch.release_records()
            if len(chunk) >= _SPILL_CHUNK:
                runs.append(_spill_run(tmpdir, len(runs), chunk))
                chunk = []
        if chunk:
            runs.append(_spill_run(tmpdir, len(runs), chunk))
        runs = _reduce_runs(runs, tmpdir)
        if runs:
            _merge_into_index(runs, index, drop_tombstoned)
        return index
    finally:
        for path in runs:
            try:
                os.remove(path)
            except OSError:
                pass
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass


def _spill_run(tmpdir, serial, entries):
    entries.sort(key=lambda e: (e[0], e[1]))
    return _write_run(os.path.join(tmpdir, "run-%06d" % serial), entries)


def _write_run(path, entries):
    with open(path, "wb") as fh:
        for key, offset, tombstone in entries:
            fh.write(len(key).to_bytes(4, "big"))
            fh.write(key)
            fh.write(offset.to_bytes(8, "big", signed=True))
            fh.write(b"\x01" if tombstone else b"\x00")
    return path


def _iter_run(path):
    with open(path, "rb") as fh:
        while True:
            head = fh.read(4)
            if not head:
                return
            key_len = int.from_bytes(head, "big")
            key = fh.read(key_len)
            offset = int.from_bytes(fh.read(8), "big", signed=True)
            tombstone = fh.read(1) == b"\x01"
            yield key, offset, tombstone


def _reduce_runs(runs, tmpdir):
    """Merge runs in groups so the final k-way merge keeps few files open."""
    serial = len(runs)
    while len(runs) > _MAX_OPEN_RUNS:
        merged = []
        for start in range(0, len(runs), _MAX_OPEN_RUNS):
            group = runs[start:start + _MAX_OPEN_RUNS]
            path = os.path.join(tmpdir, "merge-%06d" % serial)
            serial += 1
            _write_run(path, heapq.merge(*[_iter_run(p) for p in group]))
            for p in group:
                try:
                    os.remove(p)
                except OSError:
                    pass
            merged.append(path)
        runs = merged
    return runs


def _merge_into_index(runs, index, drop_tombstoned):
    current_key = None
    latest_offset = None
    latest_tomb = False
    for key, offset, tombstone in heapq.merge(
            *[_iter_run(p) for p in runs]):
        if key != current_key:
            if current_key is not None and \
                    not (drop_tombstoned and latest_tomb):
                index.add(latest_offset)
            current_key = key
        latest_offset = offset
        latest_tomb = tombstone
    if current_key is not None and not (drop_tombstoned and latest_tomb):
        index.add(latest_offset)
