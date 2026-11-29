"""Local-file segment storage.

A segment is a directory containing only local JSON files -- there is no
broker socket or remote storage involved:

``<segment>/log.json``
    List of records: ``offset``, ``position``, ``size``, ``crc_ok``.
``<segment>/index.json``
    Sparse offset index: list of ``offset`` / ``position`` pairs.
``<segment>/index_summary.json``
    Index checksum metadata: ``checksum``, ``checksum_ok``, ``entry_count``.
``<segment>/log_tail.json``
    Readable tail: ``valid_end_position`` and optional ``valid_end_offset``.
``<segment>/consumers.json``
    Checkpoints: ``consumer_id``, ``next_offset``, ``epoch``.
``<segment>/crashes.json``
    Crash events: ``seq``, ``fsynced_position``, ``reason``.

The repair report is written to ``<segment>/repair_report.json``.
"""

import json
import os
from dataclasses import asdict

from .models import (
    ConsumerCheckpoint,
    CrashEvent,
    IndexEntry,
    IndexSummary,
    LogRecord,
    LogTail,
    RepairResult,
)
from .repairer import repair_index

LOG_FILE = "log.json"
INDEX_FILE = "index.json"
INDEX_SUMMARY_FILE = "index_summary.json"
LOG_TAIL_FILE = "log_tail.json"
CONSUMERS_FILE = "consumers.json"
CRASHES_FILE = "crashes.json"
REPAIR_REPORT_FILE = "repair_report.json"


def _load_json(path, default):
    if not os.path.exists(path):
        return default
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def load_segment(segment_dir):
    """Load every local file that describes one segment."""

    segment = [
        LogRecord(
            offset=item["offset"],
            position=item["position"],
            size=item["size"],
            crc_ok=item.get("crc_ok", True),
        )
        for item in _load_json(os.path.join(segment_dir, LOG_FILE), [])
    ]
    index_entries = [
        IndexEntry(offset=item["offset"], position=item["position"])
        for item in _load_json(os.path.join(segment_dir, INDEX_FILE), [])
    ]

    summary_data = _load_json(
        os.path.join(segment_dir, INDEX_SUMMARY_FILE),
        {"checksum": "", "checksum_ok": True, "entry_count": 0},
    )
    index_summary = IndexSummary(
        checksum=summary_data.get("checksum", ""),
        checksum_ok=summary_data.get("checksum_ok", True),
        entry_count=summary_data.get("entry_count", 0),
    )

    tail_data = _load_json(
        os.path.join(segment_dir, LOG_TAIL_FILE),
        {"valid_end_position": 0, "valid_end_offset": None},
    )
    log_tail = LogTail(
        valid_end_position=tail_data["valid_end_position"],
        valid_end_offset=tail_data.get("valid_end_offset"),
    )

    consumer_positions = [
        ConsumerCheckpoint(
            consumer_id=item["consumer_id"],
            next_offset=item["next_offset"],
            epoch=item.get("epoch", 0),
        )
        for item in _load_json(os.path.join(segment_dir, CONSUMERS_FILE), [])
    ]
    crash_events = [
        CrashEvent(
            seq=item["seq"],
            fsynced_position=item["fsynced_position"],
            reason=item.get("reason", ""),
        )
        for item in _load_json(os.path.join(segment_dir, CRASHES_FILE), [])
    ]

    return {
        "segment": segment,
        "index_entries": index_entries,
        "index_summary": index_summary,
        "log_tail": log_tail,
        "consumer_positions": consumer_positions,
        "crash_events": crash_events,
    }


def load_anchor(segment_dir):
    """Load the trusted offset/position anchor from ``anchor.json``."""

    data = _load_json(
        os.path.join(segment_dir, "anchor.json"),
        {"offset": 0, "position": 0},
    )
    return data["offset"], data["position"]


def repair_segment(segment_dir):
    # type: (str) -> RepairResult
    """Load a local segment directory, repair it, and write the report."""

    bundle = load_segment(segment_dir)
    anchor_offset, anchor_position = load_anchor(segment_dir)
    result = repair_index(
        segment=bundle["segment"],
        index_entries=bundle["index_entries"],
        anchor_offset=anchor_offset,
        anchor_position=anchor_position,
        index_summary=bundle["index_summary"],
        log_tail=bundle["log_tail"],
        consumer_positions=bundle["consumer_positions"],
        crash_events=bundle["crash_events"],
    )
    write_report(segment_dir, result)
    return result


def write_report(segment_dir, result):
    # type: (str, RepairResult) -> str
    report_path = os.path.join(segment_dir, REPAIR_REPORT_FILE)
    payload = asdict(result)
    with open(report_path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    return report_path


def write_segment(segment_dir, **parts):
    """Persist segment parts as local JSON files (used by tests/tooling)."""

    os.makedirs(segment_dir, exist_ok=True)
    file_map = {
        "segment": (LOG_FILE, LogRecord),
        "index_entries": (INDEX_FILE, IndexEntry),
        "index_summary": (INDEX_SUMMARY_FILE, IndexSummary),
        "log_tail": (LOG_TAIL_FILE, LogTail),
        "consumer_positions": (CONSUMERS_FILE, ConsumerCheckpoint),
        "crash_events": (CRASHES_FILE, CrashEvent),
    }

    for name, value in parts.items():
        if name == "anchor":
            path = os.path.join(segment_dir, "anchor.json")
            with open(path, "w", encoding="utf-8") as handle:
                json.dump(value, handle, sort_keys=True)
            continue
        if name not in file_map or value is None:
            continue
        filename, _ = file_map[name]
        serializable = _serialize(value)
        with open(
            os.path.join(segment_dir, filename), "w", encoding="utf-8"
        ) as handle:
            json.dump(serializable, handle, indent=2, sort_keys=True)


def _serialize(value):
    if hasattr(value, "__dataclass_fields__"):
        return asdict(value)
    if isinstance(value, list):
        return [asdict(item) if hasattr(item, "__dataclass_fields__") else item
                for item in value]
    return value
