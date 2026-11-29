"""Core index repair engine.

The engine is pure Python with no I/O so that it is easy to unit test.  It
consumes in-memory representations of the local segment files and produces a
repair plan plus an error map.

Error codes
-----------
INDEX_CHECKSUM_MISMATCH   index summary checksum does not match the file
BAD_INDEX_POSITION        index entry points at a non-existent physical slot
STALE_INDEX_POSITION      index entry points at the wrong record position
DANGLING_INDEX_ENTRY      index entry references an offset beyond the safe end
DUPLICATE_INDEX_OFFSET    two index entries carry the same offset
UNORDERED_INDEX_OFFSET    index offsets are not strictly increasing
DUPLICATE_LOG_OFFSET      two log records carry the same offset
LOG_OFFSET_OUT_OF_ORDER   log offsets are not strictly increasing
LOG_POSITION_GAP          a log record does not start where the prior one ends
BAD_CRC                   a record failed its local CRC check
TAIL_CORRUPT              a record lies past the declared readable log tail
UNCONFIRMED_TAIL          a record was not fsynced before a recorded crash
ANCHOR_MISMATCH           the supplied offset/position anchor is inconsistent
ANCHOR_OUT_OF_RANGE       the anchor is not inside the recoverable window
CONSUMER_OUT_OF_BOUNDS    a consumer position fell outside the safe window
"""

from typing import Dict, List, Optional, Tuple

from .models import (
    ConsumerCheckpoint,
    CrashEvent,
    IndexEntry,
    IndexSummary,
    LogRecord,
    LogTail,
    RebuildAction,
    RepairError,
    RepairResult,
)


def repair_index(
    segment,
    index_entries,
    anchor_offset,
    anchor_position,
    index_summary,
    log_tail,
    consumer_positions,
    crash_events,
):
    # type: (List[LogRecord], List[IndexEntry], int, int, IndexSummary, LogTail, List[ConsumerCheckpoint], List[CrashEvent]) -> RepairResult
    """Compute the safely rebuildable index range for one segment.

    Parameters mirror the local segment files:

    * ``segment``           -- every record physically present in the log;
    * ``index_entries``     -- the (possibly corrupt) sparse offset index;
    * ``anchor_offset`` / ``anchor_position`` -- one trusted offset/position
      pair, for example a previously snapshotted sparse index entry;
    * ``index_summary``     -- checksum metadata for the existing index;
    * ``log_tail``          -- readable tail of the local log file;
    * ``consumer_positions`` -- latest checkpoint per consumer;
    * ``crash_events``      -- crashes with their fsync watermarks.
    """

    result = RepairResult()

    safe_records, safe_end_position, base_offset = _build_safe_prefix(
        segment, log_tail, crash_events, result
    )

    record_by_offset, record_by_position = _index_safe_records(
        safe_records, result
    )

    window_start, window_end = _recoverable_window(
        anchor_offset,
        anchor_position,
        base_offset,
        record_by_offset,
        record_by_position,
        result,
    )

    rebuild_order = _plan_rebuild(
        index_entries,
        index_summary,
        record_by_offset,
        record_by_position,
        window_start,
        window_end,
        result,
    )

    consumer_resets = _repair_consumers(
        consumer_positions, window_start, window_end, base_offset, result
    )

    result.recoverable_start_offset = window_start
    result.recoverable_end_offset = window_end
    result.rebuild_order = rebuild_order
    result.consumer_resets = consumer_resets
    result.safe_end_position = safe_end_position
    return result


# ---------------------------------------------------------------------------
# Safe log prefix
# ---------------------------------------------------------------------------


def _build_safe_prefix(segment, log_tail, crash_events, result):
    # type: (List[LogRecord], LogTail, List[CrashEvent], RepairResult) -> Tuple[List[LogRecord], int, int]
    if not segment:
        return [], log_tail.valid_end_position, 0

    base_offset = segment[0].offset

    # A crash watermark limits how far the log is confirmed even when CRCs
    # pass.  Take the earliest (strictest) crash boundary.
    crash_boundary = None
    for event in sorted(crash_events, key=lambda item: item.seq):
        if crash_boundary is None or event.fsynced_position < crash_boundary:
            crash_boundary = event.fsynced_position

    safe_records = []  # type: List[LogRecord]
    expected_position = segment[0].position

    for record in segment:
        if not record.crc_ok:
            result.errors.append(
                RepairError(
                    "BAD_CRC",
                    "record failed CRC check; prefix ends here",
                    offset=record.offset,
                    position=record.position,
                )
            )
            break

        if record.position != expected_position:
            result.errors.append(
                RepairError(
                    "LOG_POSITION_GAP",
                    "record starts at %d but %d was expected"
                    % (record.position, expected_position),
                    offset=record.offset,
                    position=record.position,
                )
            )
            break

        if record.position >= log_tail.valid_end_position:
            result.errors.append(
                RepairError(
                    "TAIL_CORRUPT",
                    "record starts at or beyond the readable log tail %d"
                    % log_tail.valid_end_position,
                    offset=record.offset,
                    position=record.position,
                )
            )
            break

        if crash_boundary is not None and record.position >= crash_boundary:
            result.errors.append(
                RepairError(
                    "UNCONFIRMED_TAIL",
                    "record was not fsynced before crash (boundary %d)"
                    % crash_boundary,
                    offset=record.offset,
                    position=record.position,
                )
            )
            break

        safe_records.append(record)
        expected_position = record.position + record.size

    if safe_records:
        safe_end_position = safe_records[-1].position + safe_records[-1].size
    else:
        safe_end_position = segment[0].position

    # Never claim more safe bytes than the log tail itself declares.
    safe_end_position = min(safe_end_position, log_tail.valid_end_position)
    return safe_records, safe_end_position, base_offset


# ---------------------------------------------------------------------------
# Record lookup tables
# ---------------------------------------------------------------------------


def _index_safe_records(safe_records, result):
    # type: (List[LogRecord], RepairResult) -> Tuple[Dict[int, LogRecord], Dict[int, LogRecord]]
    record_by_offset = {}  # type: Dict[int, LogRecord]
    record_by_position = {}  # type: Dict[int, LogRecord]
    previous_offset = None

    for record in safe_records:
        if previous_offset is not None and record.offset < previous_offset:
            result.errors.append(
                RepairError(
                    "LOG_OFFSET_OUT_OF_ORDER",
                    "offset %d follows offset %d"
                    % (record.offset, previous_offset),
                    offset=record.offset,
                    position=record.position,
                )
            )
            break
        if record.offset in record_by_offset:
            result.errors.append(
                RepairError(
                    "DUPLICATE_LOG_OFFSET",
                    "duplicate offset; first physical record is authoritative",
                    offset=record.offset,
                    position=record.position,
                )
            )
            continue

        record_by_offset[record.offset] = record
        record_by_position[record.position] = record
        previous_offset = record.offset

    return record_by_offset, record_by_position


# ---------------------------------------------------------------------------
# Recoverable window
# ---------------------------------------------------------------------------


def _recoverable_window(
    anchor_offset,
    anchor_position,
    base_offset,
    record_by_offset,
    record_by_position,
    result,
):
    # type: (int, int, int, Dict[int, LogRecord], Dict[int, LogRecord], RepairResult) -> Tuple[Optional[int], Optional[int]]
    if not record_by_offset:
        return None, None

    window_end = max(record_by_offset)
    window_start = base_offset

    anchored_record = record_by_offset.get(anchor_offset)
    position_record = record_by_position.get(anchor_position)

    anchor_valid = (
        anchored_record is not None
        and position_record is not None
        and anchored_record is position_record
        and anchored_record.position == anchor_position
    )

    if not anchor_valid:
        if anchor_offset in record_by_offset or anchor_position in record_by_position:
            result.errors.append(
                RepairError(
                    "ANCHOR_MISMATCH",
                    "anchor offset %d / position %d is inconsistent"
                    % (anchor_offset, anchor_position),
                    offset=anchor_offset,
                    position=anchor_position,
                )
            )
        else:
            result.errors.append(
                RepairError(
                    "ANCHOR_OUT_OF_RANGE",
                    "anchor offset %d / position %d is outside the safe prefix"
                    % (anchor_offset, anchor_position),
                    offset=anchor_offset,
                    position=anchor_position,
                )
            )
    else:
        # The anchor is one trustworthy fixed point; everything from it up to
        # the safe end can be rebuilt deterministically.
        window_start = anchor_offset

    return window_start, window_end


# ---------------------------------------------------------------------------
# Rebuild plan
# ---------------------------------------------------------------------------


def _plan_rebuild(
    index_entries,
    index_summary,
    record_by_offset,
    record_by_position,
    window_start,
    window_end,
    result,
):
    # type: (List[IndexEntry], IndexSummary, Dict[int, LogRecord], Dict[int, LogRecord], Optional[int], Optional[int], RepairResult) -> List[RebuildAction]
    if window_start is None or window_end is None:
        return []

    if not index_summary.checksum_ok:
        result.errors.append(
            RepairError(
                "INDEX_CHECKSUM_MISMATCH",
                "index summary checksum %r failed verification"
                % index_summary.checksum,
            )
        )

    accepted_entries = _sanitize_index_entries(index_entries, result)

    # Validate every accepted entry, including entries pointing outside the
    # recoverable window (they are the ones that made consumers skip messages).
    for offset in sorted(accepted_entries):
        entry = accepted_entries[offset]
        record = record_by_offset.get(offset)
        if record is None:
            result.errors.append(
                RepairError(
                    "DANGLING_INDEX_ENTRY",
                    "index offset has no surviving log record",
                    offset=offset,
                    position=entry.position,
                )
            )
        elif entry.position not in record_by_position:
            result.errors.append(
                RepairError(
                    "BAD_INDEX_POSITION",
                    "index position does not point at a record start",
                    offset=offset,
                    position=entry.position,
                )
            )
        elif entry.position != record.position:
            result.errors.append(
                RepairError(
                    "STALE_INDEX_POSITION",
                    "index points at %d but record starts at %d"
                    % (entry.position, record.position),
                    offset=offset,
                    position=entry.position,
                )
            )

    # Emit the rebuild order: ascending offsets, keeping valid entries and
    # rebuilding everything missing or proven corrupt.
    rebuild_order = []  # type: List[RebuildAction]
    for offset in range(window_start, window_end + 1):
        record = record_by_offset.get(offset)
        if record is None:
            continue
        entry = accepted_entries.get(offset)
        if entry is not None and entry.position == record.position:
            rebuild_order.append(RebuildAction(offset, record.position, "keep"))
        else:
            rebuild_order.append(
                RebuildAction(offset, record.position, "rebuild")
            )

    return rebuild_order


def _sanitize_index_entries(index_entries, result):
    # type: (List[IndexEntry], RepairResult) -> Dict[int, IndexEntry]
    accepted = {}  # type: Dict[int, IndexEntry]
    previous_offset = None

    for entry in index_entries:
        if entry.offset in accepted:
            result.errors.append(
                RepairError(
                    "DUPLICATE_INDEX_OFFSET",
                    "duplicate index entry is dropped",
                    offset=entry.offset,
                    position=entry.position,
                )
            )
            continue
        if previous_offset is not None and entry.offset <= previous_offset:
            result.errors.append(
                RepairError(
                    "UNORDERED_INDEX_OFFSET",
                    "index offsets must be strictly increasing; entry dropped",
                    offset=entry.offset,
                    position=entry.position,
                )
            )
            continue

        accepted[entry.offset] = entry
        previous_offset = entry.offset

    return accepted


# ---------------------------------------------------------------------------
# Consumer positions
# ---------------------------------------------------------------------------


def _repair_consumers(
    consumer_positions, window_start, window_end, base_offset, result
):
    # type: (List[ConsumerCheckpoint], Optional[int], Optional[int], int, RepairResult) -> List[ConsumerCheckpoint]
    # Concurrent checkpoints for the same consumer: highest epoch wins.
    latest = {}  # type: Dict[str, ConsumerCheckpoint]
    for checkpoint in consumer_positions:
        current = latest.get(checkpoint.consumer_id)
        if current is None or checkpoint.epoch > current.epoch:
            latest[checkpoint.consumer_id] = checkpoint

    resets = []  # type: List[ConsumerCheckpoint]
    for consumer_id in sorted(latest):
        checkpoint = latest[consumer_id]
        corrected = checkpoint.next_offset

        if window_end is None:
            lower_bound = base_offset
            upper_bound = base_offset
        else:
            lower_bound = window_start
            upper_bound = window_end + 1

        if corrected < lower_bound:
            corrected = lower_bound
        elif corrected > upper_bound:
            corrected = upper_bound

        if corrected != checkpoint.next_offset:
            result.errors.append(
                RepairError(
                    "CONSUMER_OUT_OF_BOUNDS",
                    "consumer %r position %d clamped to %d"
                    % (consumer_id, checkpoint.next_offset, corrected),
                    offset=checkpoint.next_offset,
                )
            )
            resets.append(
                ConsumerCheckpoint(
                    consumer_id, corrected, checkpoint.epoch + 1
                )
            )
        else:
            resets.append(
                ConsumerCheckpoint(
                    consumer_id, checkpoint.next_offset, checkpoint.epoch
                )
            )

    return resets
