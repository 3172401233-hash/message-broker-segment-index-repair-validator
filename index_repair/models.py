"""Data model for segment index repair.

Compatible with Python 3.8.2: only ``typing`` generics and ``dataclasses``
features available in that release are used.
"""

from dataclasses import dataclass, field
from typing import List, Optional


# ---------------------------------------------------------------------------
# Input model
# ---------------------------------------------------------------------------


@dataclass
class LogRecord:
    """One message record physically stored in the segment log file.

    ``crc_ok`` mirrors the local CRC check result.  A record with a bad CRC
    means the record itself (and everything after it on disk) cannot be
    trusted.
    """

    offset: int
    position: int
    size: int
    crc_ok: bool = True


@dataclass
class IndexEntry:
    """One sparse offset-index entry (relative offset -> physical position)."""

    offset: int
    position: int


@dataclass
class IndexSummary:
    """Checksum/summary metadata for the on-disk index file."""

    checksum: str
    checksum_ok: bool = True
    entry_count: int = 0


@dataclass
class LogTail:
    """The readable tail of the local log file.

    ``valid_end_position`` is the first byte that does not belong to a fully
    written record; records starting at or beyond it are torn tail writes.
    ``valid_end_offset`` is the offset of the last fully written record, when
    known.
    """

    valid_end_position: int
    valid_end_offset: Optional[int] = None


@dataclass
class ConsumerCheckpoint:
    """A consumer position checkpoint, identified by group/consumer id.

    Higher ``epoch`` wins when the same consumer id appears more than once,
    which models concurrently written checkpoints.
    """

    consumer_id: str
    next_offset: int
    epoch: int = 0


@dataclass
class CrashEvent:
    """A crash recorded against the segment.

    ``fsynced_position`` is the highest byte known to have been flushed
    before the crash; anything starting at or beyond it is unconfirmed.
    """

    seq: int
    fsynced_position: int
    reason: str = ""


# ---------------------------------------------------------------------------
# Output model
# ---------------------------------------------------------------------------


@dataclass
class RepairError:
    """A single problem discovered while validating the segment."""

    code: str
    message: str
    offset: Optional[int] = None
    position: Optional[int] = None


@dataclass
class RebuildAction:
    """One entry in the ordered index rebuild plan."""

    offset: int
    position: int
    action: str  # "rebuild" (missing/corrupt) or "keep" (already valid)


@dataclass
class RepairResult:
    """Full result of an index repair run."""

    errors: List[RepairError] = field(default_factory=list)
    recoverable_start_offset: Optional[int] = None
    recoverable_end_offset: Optional[int] = None
    rebuild_order: List[RebuildAction] = field(default_factory=list)
    consumer_resets: List[ConsumerCheckpoint] = field(default_factory=list)
    safe_end_position: int = 0

    def error_codes(self) -> List[str]:
        return [error.code for error in self.errors]
