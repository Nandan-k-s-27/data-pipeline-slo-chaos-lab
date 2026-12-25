"""Command line of the drill runner: python -m drills --help"""

import argparse
import json

from drills import alerting_down, corrupt_file, kill_mid_load, permission_revoked, report, silent_source
from drills.lab import Lab, wait_until
from drills.reconcile import LOST, reconcile
from drills.runner import is_ready, run_drill

DRILLS = {
    module.DRILL.name: module.DRILL
    for module in (kill_mid_load, corrupt_file, permission_revoked, silent_source, alerting_down)
}

# Twelve minutes of history make the six-hour rule need as many stale samples as the one-hour rule,
# so that a new installation does not page earlier than an old one.
MIN_HISTORY = 720


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m drills", description="Break the lab on purpose and time it.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="show the drills")
    commands.add_parser("reconcile", help="compare the loaded data with the source")
    commands.add_parser("report", help="write the results table into the README")
    ready = commands.add_parser("wait-ready", help="wait until all pipelines are healthy after a start")
    ready.add_argument("--limit", type=float, default=600, metavar="SECONDS")
    run = commands.add_parser("run", help="run one drill")
    run.add_argument("name", choices=DRILLS)
    run.add_argument("--round", default="after", help="label for the results table (default: %(default)s)")
    run.add_argument("--min-history", type=float, default=MIN_HISTORY, metavar="SECONDS")
    run.add_argument("--limit", type=float, metavar="SECONDS", help="give up on detection after this long")
    run.add_argument("--require-detection", action="store_true", help="exit with 1 if it was missed or data was lost")
    options = parser.parse_args()

    if options.command == "list":
        for drill in DRILLS.values():
            print(f"{drill.number}  {drill.name:<20} {drill.title}")
        return
    if options.command == "report":
        report.main(DRILLS.values())
        return
    with Lab() as lab:
        if options.command == "reconcile":
            with lab.database() as conn:
                for dataset in LOST:
                    print(dataset, reconcile(conn, dataset))
            return
        if options.command == "wait-ready":
            wait_until(lambda: is_ready(lab), options.limit, "all pipelines are healthy", poll=5)
            print("ready")
            return
        result = run_drill(lab, DRILLS[options.name], options.round, options.min_history, options.limit)
    print(json.dumps(result, indent=2))
    healed = result["recovered_after_s"] is not None and not (result["rows_lost"] or result["rows_duplicated"])
    if options.require_detection and (result["detected_after_s"] is None or not healed):
        raise SystemExit("The drill was not detected, or the data did not recover.")


if __name__ == "__main__":
    main()
