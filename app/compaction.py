"""Log compaction planning and streaming export.

Safety rules implemented here:

* The compaction upper bound is the minimum of
  (a) the earliest unread offset over *all* consumer groups of the
      partition,
  (b) the first offset of every non-superseded pending transaction or
      transaction whose control marker lies at/after the bound, and
  (c) the base offset of a multi-record batch that crosses the bound.
* Only batches fully below the upper bound are eligible; a crossing batch
  and everything after it are copied byte-for-byte.
* Aborted transactions and superseded producer epochs are removed before
  the bound; empty committed transactions are removed together with their
  COMMIT marker.
* For each key, only the highest-offset committed non-tombstone record
  survives (tombstones before the bound have already served their purpose).
* Untouched batches and the whole tail (anything from the upper bound on)
  are copied byte-for-byte.  Rewritten batches keep their base offset and
  all header fields except length / lastOffsetDelta / maxTimestamp / CRC,
  which are recomputed.
"""

import os

from .codec import build_batch
from .segment import SegmentView, SegmentError

from .dedup import build_survivor_index as _build_survivor_index


def _dedup_survivor_ids(view, eligible):
    """Return the membership index of records surviving compaction dedup."""
    return _build_survivor_index(
        [view.batches[idx] for idx in sorted(eligible)],
        drop_tombstoned=True)


class SurvivorView:
    """Lazy mapping of rewritten batch index -> surviving records.

    The public shape (``items()``, ``get()``, ``pop()``, ``in``) matches the
    former dict, but records are decoded from the segment on demand so a
    compaction plan never pins every rewritten batch's records at once.
    """

    def __init__(self, plan):
        self._plan = plan

    def __contains__(self, idx):
        return idx in self._plan.rewritten_batches

    def __len__(self):
        return len(self._plan.rewritten_batches)

    def __iter__(self):
        return iter(sorted(self._plan.rewritten_batches))

    def keys(self):
        return list(self)

    def get(self, idx, default=None):
        if idx not in self._plan.rewritten_batches:
            return default
        return self._plan._survivors_for(idx)

    def pop(self, idx, default=None):
        if idx not in self._plan.rewritten_batches:
            return default
        records = self._plan._survivors_for(idx)
        # Drop the cached decode; the batch itself stays in the rewritten
        # set so plan bookkeeping remains stable after an export.
        self._plan.view.batches[idx].release_records()
        return records

    def items(self):
        for idx in sorted(self._plan.rewritten_batches):
            yield idx, self._plan._survivors_for(idx)


class CompactionPlan:
    def __init__(self, view: SegmentView, earliest_unread,
                 group_offsets=None):
        self.view = view
        self.group_offsets = list(group_offsets) if group_offsets else None
        if self.group_offsets:
            # Safety is defined by the slowest consumer of the partition.
            self.earliest_unread = min(self.group_offsets)
        else:
            self.earliest_unread = earliest_unread
        self.upper_bound = self.earliest_unread
        self.bound_reasons = []
        self.actions = []          # per eligible batch
        self.kept_batches = set()  # indexes copied verbatim
        self.dropped_batches = set()
        self.rewritten_batches = set()
        self.survivors_by_batch = {}
        self.dropped_keys = 0
        self.removed_tombstones = 0
        self._bound_seen = set()

    # ------------------------------------------------------------------
    def record_crossing(self):
        """Index of the batch whose interior crosses the current bound.

        A batch qualifies when its base offset is strictly below the bound
        but its last offset is at or above it: compaction must not rewrite
        it, because records at/after the bound (possibly a tombstone the
        consumer still needs) would be dropped.  Returns ``None`` when the
        bound already falls on a batch boundary.
        """
        for idx, batch in enumerate(self.view.batches):
            if batch.base_offset >= self.upper_bound:
                return None
            if batch.last_offset >= self.upper_bound:
                return idx
        return None

    def bound_reason_details(self):
        """Bound provenance including the crossing batch, if any.

        The crossing batch is recomputed from the final bound so its
        selection criteria are auditable in the plan output.
        """
        details = list(self.bound_reasons)
        crossing = self.record_crossing()
        if crossing is not None:
            batch = self.view.batches[crossing]
            details.append({
                "batch_index": crossing,
                "base_offset": batch.base_offset,
                "last_offset": batch.last_offset,
                "reason": "batch crosses unread position; kept whole",
            })
        return details

    def _compute_bound(self):
        view = self.view
        unread = self.earliest_unread
        candidates = [unread]

        # Whether a transaction straddles depends on the *effective* bound
        # (which a crossing batch can lower), so evaluate it only after
        # resolving batch crossing.  First find the raw consumer bound.
        bound = unread
        crossing = None
        for idx, batch in enumerate(view.batches):
            if batch.base_offset >= bound:
                break
            if batch.last_offset >= bound:
                crossing = idx
                break
        if crossing is not None:
            bound = view.batches[crossing].base_offset

        for txn in view.transaction_list():
            if getattr(txn, "dangling_marker", False):
                continue
            first = txn.first_offset
            if first >= bound:
                continue
            if txn.state == "PENDING":
                max_epoch = view.max_epoch.get(txn.producer_id,
                                              txn.producer_epoch)
                if max_epoch > txn.producer_epoch:
                    continue  # superseded pending transaction
                straddles = True
                reason = "pending transaction"
            else:
                # A committed/aborted group straddles when its control
                # marker lies at or after the bound; the data itself may
                # sit wholly below it.
                marker = txn.marker_offset
                straddles = marker is not None and marker >= bound
                reason = "transaction marker at or after unread position"
            if straddles:
                candidates.append(first)
                reason_key = (txn.producer_id, txn.producer_epoch,
                              txn.first_offset)
                if reason_key not in self._bound_seen:
                    self._bound_seen.add(reason_key)
                    self.bound_reasons.append({
                        "producer_id": txn.producer_id,
                        "producer_epoch": txn.producer_epoch,
                        "state": txn.state,
                        "first_offset": first,
                        "reason": reason,
                    })

        # A transaction pin can itself land inside a batch; resolve once
        # more so no eligible batch ever has records at/after the bound.
        bound = min(candidates)
        for batch in view.batches:
            if batch.base_offset < bound <= batch.last_offset:
                bound = batch.base_offset
                break
            if batch.base_offset >= bound:
                break
        self.upper_bound = bound
        return bound

    def build(self):
        view = self.view
        # Re-planning from scratch keeps build() idempotent even when a
        # caller chains .build() on top of plan_compaction().
        self.actions = []
        self.kept_batches = set()
        self.dropped_batches = set()
        self.rewritten_batches = set()
        self.survivors_by_batch = {}
        self.dropped_keys = 0
        self.removed_tombstones = 0
        self.bound_reasons = []
        self._bound_seen = set()
        self._survivor_ids = set()
        bound = self._compute_bound()
        batches = view.batches

        # Phase 1: classify every data batch.  Decisions are collected in a
        # single map first so the keep/drop/rewrite sets stay disjoint.
        # Only batches *fully below* the bound are eligible; a batch that
        # merely starts below it is a crossing batch and stays untouched
        # (the bound computation already pinned itself to its base offset,
        # this is belt and braces).
        decision = {}                       # batch index -> action string
        eligible = set()
        for idx, batch in enumerate(batches):
            if batch.is_control or batch.last_offset >= bound:
                continue
            if batch.base_offset >= bound:
                continue
            state = view.batch_state(batch)
            if state != "COMMITTED":
                decision[idx] = ("drop", state)
            else:
                eligible.add(idx)

        # Highest-offset committed non-tombstone record per key, restricted
        # to eligible (pre-bound, visible) batches.  A tombstone at or after
        # the winning offset removes the key from the export entirely.
        surviving_record_ids = _dedup_survivor_ids(view, eligible)
        # Remember the survivor index for classifying batches and for
        # lazily re-decoding rewritten batches at export time.
        self._survivor_ids = surviving_record_ids

        for idx in eligible:
            batch = batches[idx]
            all_records = batch.records()
            survivors = [r for r in all_records
                         if r.offset in surviving_record_ids]
            self.removed_tombstones += sum(
                1 for r in all_records if r.value is None)
            if not survivors:
                decision[idx] = (
                    "drop", "all records superseded or tombstoned")
                self.dropped_keys += len(all_records)
                batch.release_records()
            elif len(survivors) == len(all_records):
                decision[idx] = ("keep", "all records survive")
                # Verbatim copy does not need decoded records at all.
                batch.release_records()
            else:
                decision[idx] = (
                    "rewrite",
                    "drop %d superseded/tombstone record(s)"
                    % (len(all_records) - len(survivors)))
                # Do not retain the full decoded list: survivors are
                # re-decoded from the source buffer when the batch is
                # re-sealed during export.
                self.dropped_keys += len(all_records) - len(survivors)
                batch.release_records()

        self.survivors_by_batch = SurvivorView(self)

        # Phase 2: control markers below the bound.  A marker survives only
        # when the transaction it closes still has a surviving data batch;
        # aborted, superseded, empty and dangling markers are removed with
        # the data.  Markers at/after the bound, like all tail batches, are
        # copied verbatim.
        for idx, batch in enumerate(batches):
            if not batch.is_control:
                continue
            if batch.base_offset >= bound:
                decision[idx] = ("keep", "tail batch (>= bound)")
                continue
            txn = view.transactions.get(view.batch_txn.get(idx))
            if txn is None or getattr(txn, "dangling_marker", False):
                decision[idx] = (
                    "drop", "dangling control marker")
                continue
            live = [i for i in txn.data_batches
                    if decision.get(i, ("drop",))[0] in
                    ("keep", "rewrite")]
            if live:
                decision[idx] = (
                    "keep", "%s marker for surviving transaction"
                    % txn.state)
            else:
                decision[idx] = (
                    "drop",
                    "transaction has no surviving data "
                    "(aborted/superseded/empty); marker removed")

        # Phase 3: every remaining batch at/after the bound is an untouched
        # tail batch.
        for idx, batch in enumerate(batches):
            if idx not in decision:
                decision[idx] = ("keep", "untouched batch")

        # Phase 4: materialize the disjoint sets and action list.
        for idx, batch in enumerate(batches):
            action, reason = decision[idx]
            self.actions.append({
                "batch_index": idx,
                "base_offset": batch.base_offset,
                "action": action,
                "reason": reason,
            })
            if action == "keep":
                self.kept_batches.add(idx)
            elif action == "rewrite":
                self.rewritten_batches.add(idx)
            else:
                self.dropped_batches.add(idx)

        self.actions.sort(key=lambda a: a["batch_index"])
        return self

    # ------------------------------------------------------------------
    def _survivors_for(self, idx):
        batch = self.view.batches[idx]
        return [r for r in batch.records()
                if r.offset in self._survivor_ids]

    def _reseal(self, batch, records):
        compression = batch.compression
        return build_batch(
            records,
            base_offset=batch.base_offset,
            compression=compression,
            producer_id=batch.producer_id,
            producer_epoch=batch.producer_epoch,
            base_sequence=batch.base_sequence,
            is_transactional=batch.is_transactional,
            is_control=batch.is_control,
            partition_leader_epoch=batch.leader_epoch,
            base_timestamp=batch.base_timestamp,
            timestamp_type=batch.timestamp_type,
            magic=batch.magic,
        )

    def write_export(self, output_path):
        """Stream the compacted segment to *output_path*.

        Touched batches are re-sealed; every other batch is copied with
        ``sendfile`` (or a chunked fallback) so memory never grows with
        segment size.
        """
        view = self.view
        total_in = total_out = 0
        with open(output_path, "wb") as out:
            src_path = view.path
            src = None
            if src_path is not None:
                src = open(src_path, "rb")
            try:
                for idx, batch in enumerate(view.batches):
                    total_in += batch.file_end - batch.file_start
                    if idx in self.rewritten_batches:
                        survivors = self.survivors_by_batch.pop(idx, None)
                        data = self._reseal(batch, survivors)
                        out.write(data)
                        total_out += len(data)
                        # Re-sealing is done; release decoded records.
                        batch.release_records()
                    elif idx in self.dropped_batches:
                        continue
                    else:
                        length = batch.file_end - batch.file_start
                        if src is not None:
                            # Copy through the same buffered writer used for
                            # rewritten batches; mixing out.write() with raw
                            # os.write() on the descriptor would reorder
                            # buffered versus direct writes.
                            _copy_range(out, src,
                                        batch.file_start, length)
                        else:
                            out.write(view.buf[batch.file_start:
                                               batch.file_end])
                        total_out += length
            finally:
                if src is not None:
                    src.close()
            out.flush()
            os.fsync(out.fileno())
        return {
            "input_bytes": total_in,
            "output_bytes": total_out,
            "dropped_batches": sorted(self.dropped_batches),
            "rewritten_batches": sorted(self.rewritten_batches),
            "upper_bound": self.upper_bound,
        }

    def to_dict(self):
        return {
            "earliest_unread": self.earliest_unread,
            "upper_bound": self.upper_bound,
            "bound_reasons": self.bound_reasons,
            "bound_details": self.bound_reason_details(),
            "actions": self.actions,
            "dropped_key_records": self.dropped_keys,
            "removed_tombstones": self.removed_tombstones,
            "kept_batch_indexes": sorted(self.kept_batches),
            "dropped_batch_indexes": sorted(self.dropped_batches),
            "rewritten_batch_indexes": sorted(self.rewritten_batches),
        }


def _copy_range(dst, src, offset, count):
    """Copy *count* bytes from *src* at *offset* into buffered writer *dst*.

    Both files are Python file objects, so every write goes through the
    same buffering layer and ordering stays deterministic.  Peak memory is
    one 1 MiB chunk regardless of segment size.
    """
    src.seek(offset, os.SEEK_SET)
    remaining = count
    while remaining:
        chunk = src.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise OSError("unexpected EOF during segment copy")
        dst.write(chunk)
        remaining -= len(chunk)


def plan_compaction(view, earliest_unread, group_offsets=None):
    if view.fatal is not None:
        raise SegmentError(view.fatal["reason"],
                           "cannot compact a segment with a fatal parse "
                           "error", position=view.fatal.get("position"))
    offsets = ([o for o in group_offsets] if group_offsets else
               [earliest_unread])
    if any(o < 0 for o in offsets):
        raise ValueError("earliest unread offset must be >= 0")
    return CompactionPlan(view, earliest_unread,
                          group_offsets=group_offsets).build()
