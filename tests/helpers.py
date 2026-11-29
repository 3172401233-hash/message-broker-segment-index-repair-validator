"""Shared fixtures for the repairer tests."""

from index_repair.models import (
    ConsumerCheckpoint,
    CrashEvent,
    IndexEntry,
    IndexSummary,
    LogRecord,
    LogTail,
)


def build_records(offsets, start=0, record_size=20):
    """Build contiguous, CRC-valid records for the given offsets."""

    records = []
    position = start
    for offset in offsets:
        records.append(
            LogRecord(
                offset=offset,
                position=position,
                size=record_size,
                crc_ok=True,
            )
        )
        position += record_size
    return records


def healthy_tail(records):
    return LogTail(
        valid_end_position=records[-1].position + records[-1].size,
        valid_end_offset=records[-1].offset,
    )


def good_summary():
    return IndexSummary(
        checksum="ok-checksum", checksum_ok=True, entry_count=0
    )


def bad_summary():
    return IndexSummary(
        checksum="broken-checksum", checksum_ok=False, entry_count=0
    )


def entry(offset, position):
    return IndexEntry(offset=offset, position=position)


def checkpoint(consumer_id, next_offset, epoch=0):
    return ConsumerCheckpoint(
        consumer_id=consumer_id, next_offset=next_offset, epoch=epoch
    )


def crash(seq, fsynced_position, reason="power loss"):
    return CrashEvent(
        seq=seq, fsynced_position=fsynced_position, reason=reason
    )
