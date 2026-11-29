"""Command line entry point for the local segment index repairer."""

import argparse
import json
import sys
from dataclasses import asdict

from .storage import REPAIR_REPORT_FILE, repair_segment


def build_parser():
    parser = argparse.ArgumentParser(
        prog="python -m index_repair",
        description=(
            "Repair a broker segment offset index using only local segment "
            "files (log.json, index.json, index_summary.json, log_tail.json, "
            "consumers.json, crashes.json, anchor.json)."
        ),
    )
    parser.add_argument(
        "segment_dir",
        help="directory containing the local JSON segment files",
    )
    parser.add_argument(
        "--report",
        action="store_true",
        help="print the full JSON repair report to stdout",
    )
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    result = repair_segment(args.segment_dir)

    print(
        "recoverable range: %s..%s"
        % (
            result.recoverable_start_offset,
            result.recoverable_end_offset,
        )
    )
    print("errors: %d" % len(result.errors))
    for error in result.errors:
        print("  - %s %s" % (error.code, error.message))
    print(
        "rebuild actions: %d (%d keep, %d rebuild)"
        % (
            len(result.rebuild_order),
            sum(1 for action in result.rebuild_order if action.action == "keep"),
            sum(
                1
                for action in result.rebuild_order
                if action.action == "rebuild"
            ),
        )
    )
    print("report written: %s/%s" % (args.segment_dir, REPAIR_REPORT_FILE))

    if args.report:
        print(json.dumps(asdict(result), indent=2, sort_keys=True))

    return 0


if __name__ == "__main__":
    sys.exit(main())
