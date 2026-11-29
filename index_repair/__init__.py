"""Broker segment offset-index repair toolkit.

Everything in this package works against a local-file model: a segment is
represented by local JSON files (log records, offset index, index summary,
log tail, consumer positions and crash events).  No network or remote broker
connection is ever made.
"""

from .models import (
    CrashEvent,
    ConsumerCheckpoint,
    IndexEntry,
    IndexSummary,
    LogRecord,
    LogTail,
    RebuildAction,
    RepairError,
    RepairResult,
)
from .repairer import repair_index

__all__ = [
    "CrashEvent",
    "ConsumerCheckpoint",
    "IndexEntry",
    "IndexSummary",
    "LogRecord",
    "LogTail",
    "RebuildAction",
    "RepairError",
    "RepairResult",
    "repair_index",
]

__version__ = "1.0.0"
