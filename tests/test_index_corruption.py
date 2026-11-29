"""Coverage for damaged / partial offset indexes."""

import unittest

from index_repair.models import RebuildAction
from index_repair.repairer import repair_index

from .helpers import (
    bad_summary,
    build_records,
    checkpoint,
    entry,
    good_summary,
    healthy_tail,
)


class IndexCorruptionTest(unittest.TestCase):
    def setUp(self):
        # Offsets 100..104, each record 20 bytes starting at position 0.
        self.records = build_records(range(100, 105))
        self.tail = healthy_tail(self.records)

    def test_wrong_positions_and_partial_index_are_rebuilt(self):
        # Only two sparse entries exist and both point at wrong positions:
        # consumers following the index skip the real records.
        index_entries = [
            entry(100, 7),   # bad position: not a record start
            entry(102, 60),  # stale position: record 102 starts at 40
        ]
        result = repair_index(
            segment=self.records,
            index_entries=index_entries,
            anchor_offset=100,
            anchor_position=0,
            index_summary=bad_summary(),
            log_tail=self.tail,
            consumer_positions=[checkpoint("g1", 100)],
            crash_events=[],
        )

        codes = result.error_codes()
        self.assertIn("INDEX_CHECKSUM_MISMATCH", codes)
        self.assertIn("BAD_INDEX_POSITION", codes)
        self.assertIn("STALE_INDEX_POSITION", codes)

        self.assertEqual(result.recoverable_start_offset, 100)
        self.assertEqual(result.recoverable_end_offset, 104)

        actions = result.rebuild_order
        self.assertEqual([action.offset for action in actions], [100, 101, 102, 103, 104])
        self.assertTrue(
            all(action.position % 20 == 0 for action in actions)
        )
        self.assertEqual(
            [action.action for action in actions],
            ["rebuild", "rebuild", "rebuild", "rebuild", "rebuild"],
        )

    def test_valid_entries_are_kept_and_missing_ones_rebuilt(self):
        index_entries = [
            entry(100, 0),   # valid
            entry(102, 40),  # valid
        ]
        result = repair_index(
            segment=self.records,
            index_entries=index_entries,
            anchor_offset=100,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=self.tail,
            consumer_positions=[],
            crash_events=[],
        )

        self.assertEqual(result.error_codes(), [])
        actions = result.rebuild_order
        self.assertEqual(
            [action.action for action in actions],
            ["keep", "rebuild", "keep", "rebuild", "rebuild"],
        )
        positions = {action.offset: action.position for action in actions}
        self.assertEqual(positions[103], 60)

    def test_dangling_duplicate_and_unordered_entries_are_mapped(self):
        index_entries = [
            entry(101, 20),
            entry(101, 25),   # duplicate offset
            entry(100, 0),    # out of order relative to 101
            entry(109, 180),  # dangling: no surviving record
        ]
        result = repair_index(
            segment=self.records,
            index_entries=index_entries,
            anchor_offset=100,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=self.tail,
            consumer_positions=[],
            crash_events=[],
        )

        codes = result.error_codes()
        self.assertIn("DUPLICATE_INDEX_OFFSET", codes)
        self.assertIn("UNORDERED_INDEX_OFFSET", codes)
        self.assertIn("DANGLING_INDEX_ENTRY", codes)

        # The rebuild plan itself must remain strictly ordered and bounded by
        # the recoverable window regardless of the garbage entries.
        offsets = [action.offset for action in result.rebuild_order]
        self.assertEqual(offsets, sorted(offsets))
        self.assertNotIn(109, offsets)

    def test_rebuild_actions_are_rebuild_action_instances(self):
        result = repair_index(
            segment=self.records,
            index_entries=[],
            anchor_offset=100,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=self.tail,
            consumer_positions=[],
            crash_events=[],
        )
        self.assertTrue(
            all(isinstance(action, RebuildAction) for action in result.rebuild_order)
        )


if __name__ == "__main__":
    unittest.main()
