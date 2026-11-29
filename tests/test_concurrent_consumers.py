"""Coverage for concurrently written consumer checkpoints and duplicates."""

import unittest

from index_repair.repairer import repair_index

from .helpers import (
    build_records,
    checkpoint,
    entry,
    good_summary,
    healthy_tail,
)


class ConcurrentConsumersTest(unittest.TestCase):
    def setUp(self):
        self.records = build_records(range(10, 14))  # 10..13, 80 bytes
        self.tail = healthy_tail(self.records)

    def _run(self, consumers):
        return repair_index(
            segment=self.records,
            index_entries=[entry(10, 0)],
            anchor_offset=10,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=self.tail,
            consumer_positions=consumers,
            crash_events=[],
        )

    def test_highest_epoch_wins_for_concurrent_checkpoints(self):
        result = self._run(
            [
                checkpoint("g1", 99, epoch=1),   # stale, out of bounds
                checkpoint("g1", 12, epoch=5),   # latest, in bounds
                checkpoint("g1", 1000, epoch=2),
            ]
        )
        g1 = {item.consumer_id: item for item in result.consumer_resets}["g1"]
        self.assertEqual(g1.next_offset, 12)
        self.assertEqual(g1.epoch, 5)
        self.assertNotIn("CONSUMER_OUT_OF_BOUNDS", result.error_codes())

    def test_out_of_bounds_positions_are_clamped_both_sides(self):
        result = self._run(
            [
                checkpoint("behind", 2),      # below window start 10
                checkpoint("ahead", 99),      # above exclusive end 14
                checkpoint("in-range", 13),
            ]
        )
        resets = {item.consumer_id: item for item in result.consumer_resets}
        self.assertEqual(resets["behind"].next_offset, 10)
        self.assertEqual(resets["ahead"].next_offset, 14)
        self.assertEqual(resets["in-range"].next_offset, 13)
        # Clamped checkpoints bump the epoch so the reset can be applied
        # deterministically against racing checkpoints.
        self.assertEqual(resets["behind"].epoch, 1)
        self.assertEqual(resets["in-range"].epoch, 0)
        self.assertEqual(
            result.error_codes().count("CONSUMER_OUT_OF_BOUNDS"), 2
        )

    def test_duplicate_log_offset_keeps_first_physical_record(self):
        records = build_records(range(20, 24))
        # A duplicated record appended at the end with a reused offset 23.
        duplicate = build_records([23], start=80)[0]
        records.append(duplicate)
        tail = healthy_tail(records)

        result = repair_index(
            segment=records,
            index_entries=[],
            anchor_offset=20,
            anchor_position=0,
            index_summary=good_summary(),
            log_tail=tail,
            consumer_positions=[],
            crash_events=[],
        )

        self.assertIn("DUPLICATE_LOG_OFFSET", result.error_codes())
        self.assertEqual(result.recoverable_end_offset, 23)
        action_23 = [
            action for action in result.rebuild_order if action.offset == 23
        ][0]
        # First physical occurrence at position 60 is authoritative.
        self.assertEqual(action_23.position, 60)


if __name__ == "__main__":
    unittest.main()
