"""End-to-end tests through the local JSON segment files."""

import json
import os
import tempfile
import unittest

from index_repair.models import (
    IndexSummary,
    LogTail,
)
from index_repair.storage import (
    CRASHES_FILE,
    INDEX_FILE,
    INDEX_SUMMARY_FILE,
    LOG_FILE,
    LOG_TAIL_FILE,
    REPAIR_REPORT_FILE,
    load_segment,
    repair_segment,
    write_segment,
)

from .helpers import (
    build_records,
    checkpoint,
    crash,
    entry,
)


class LocalStorageTest(unittest.TestCase):
    def test_round_trip_and_report_are_local_files(self):
        records = build_records(range(0, 5))
        with tempfile.TemporaryDirectory() as segment_dir:
            write_segment(
                segment_dir,
                segment=records,
                index_entries=[entry(0, 0), entry(2, 999)],
                index_summary=IndexSummary(
                    checksum="x", checksum_ok=False, entry_count=2
                ),
                log_tail=LogTail(valid_end_position=100, valid_end_offset=4),
                consumer_positions=[checkpoint("g1", 50)],
                crash_events=[crash(1, 100)],
                anchor={"offset": 0, "position": 0},
            )

            # Every input really is an independent local file.
            for filename in (
                LOG_FILE,
                INDEX_FILE,
                INDEX_SUMMARY_FILE,
                LOG_TAIL_FILE,
                CRASHES_FILE,
                "consumers.json",
                "anchor.json",
            ):
                self.assertTrue(
                    os.path.exists(os.path.join(segment_dir, filename)),
                    filename,
                )

            bundle = load_segment(segment_dir)
            self.assertEqual(len(bundle["segment"]), 5)
            self.assertEqual(bundle["log_tail"].valid_end_position, 100)

            result = repair_segment(segment_dir)
            self.assertIn("BAD_INDEX_POSITION", result.error_codes())
            self.assertIn("INDEX_CHECKSUM_MISMATCH", result.error_codes())
            self.assertIn("CONSUMER_OUT_OF_BOUNDS", result.error_codes())
            self.assertEqual(result.recoverable_end_offset, 4)

            report_path = os.path.join(segment_dir, REPAIR_REPORT_FILE)
            with open(report_path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
            self.assertEqual(payload["recoverable_end_offset"], 4)
            self.assertTrue(payload["rebuild_order"])


if __name__ == "__main__":
    unittest.main()
