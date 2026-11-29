"""Coverage for torn tails, bad CRC tails and crash watermarks."""

import unittest

from index_repair.models import LogTail
from index_repair.repairer import repair_index

from .helpers import (
    build_records,
    checkpoint,
    crash,
    entry,
    good_summary,
)


class TailTruncationTest(unittest.TestCase):
    def setUp(self):
        self.records = build_records(range(50, 56))  # positions 0..99

    def test_tail_corrupt_truncates_recoverable_window(self):
        # Records 54 (pos 80) and 55 (pos 100) are torn tail writes: the
        # readable log ends at byte 80.
        tail = LogTail(valid_end_position=80, valid_end_offset=53)
        index_entries = [
            entry(50, 0),
            entry(54, 80),  # dangling once the tail is truncated
        ]
        result = repair_index(
            segment=self.records,
            index_entries=index_entries,
            anchor_offset=50,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=tail,
            consumer_positions=[checkpoint("g1", 55)],
            crash_events=[],
        )

        codes = result.error_codes()
        self.assertIn("TAIL_CORRUPT", codes)
        self.assertIn("DANGLING_INDEX_ENTRY", codes)
        self.assertIn("CONSUMER_OUT_OF_BOUNDS", codes)

        self.assertEqual(result.recoverable_start_offset, 50)
        self.assertEqual(result.recoverable_end_offset, 53)
        self.assertEqual(result.safe_end_position, 80)

        # Consumer 55 was one past the last safe record (53), so it is reset
        # to the exclusive high bound 54 rather than allowed to skip data.
        resets = {item.consumer_id: item for item in result.consumer_resets}
        self.assertEqual(resets["g1"].next_offset, 54)

    def test_bad_crc_stops_the_safe_prefix_early(self):
        self.records[3].crc_ok = False  # offset 53 at position 60
        tail = LogTail(valid_end_position=120, valid_end_offset=55)
        result = repair_index(
            segment=self.records,
            index_entries=[entry(50, 0)],
            anchor_offset=50,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=tail,
            consumer_positions=[],
            crash_events=[],
        )

        self.assertIn("BAD_CRC", result.error_codes())
        self.assertEqual(result.recoverable_end_offset, 52)
        self.assertEqual(result.safe_end_position, 60)

    def test_crash_watermark_cuts_unconfirmed_tail(self):
        # CRCs are fine and the tail is fully readable, but only 40 bytes had
        # been fsynced before the crash.
        tail = LogTail(valid_end_position=120, valid_end_offset=55)
        result = repair_index(
            segment=self.records,
            index_entries=[entry(50, 0), entry(52, 40)],
            anchor_offset=50,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=tail,
            consumer_positions=[checkpoint("g1", 51)],
            crash_events=[
                crash(2, 40, "power loss"),
                crash(1, 60, "earlier restart"),
            ],
        )

        self.assertIn("UNCONFIRMED_TAIL", result.error_codes())
        # Strictest crash boundary wins: 40 bytes means offsets 50..51.
        self.assertEqual(result.recoverable_end_offset, 51)
        self.assertEqual(result.safe_end_position, 40)
        offsets = [action.offset for action in result.rebuild_order]
        self.assertEqual(offsets, [50, 51])

    def test_anchor_beyond_safe_prefix_falls_back_to_base_offset(self):
        tail = LogTail(valid_end_position=40, valid_end_offset=51)
        result = repair_index(
            segment=self.records,
            index_entries=[],
            anchor_offset=54,  # truncated away
            anchor_position=80,
            index_summary=good_summary(),
            log_tail=tail,
            consumer_positions=[],
            crash_events=[],
        )

        self.assertIn("ANCHOR_OUT_OF_RANGE", result.error_codes())
        self.assertEqual(result.recoverable_start_offset, 50)
        self.assertEqual(result.recoverable_end_offset, 51)


if __name__ == "__main__":
    unittest.main()
