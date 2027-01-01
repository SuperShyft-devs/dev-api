from __future__ import annotations

from db.jobs._runtime import cli_entry
from db.jobs.housekeeping.orphan_camp_report_cleanup.command import main

if __name__ == "__main__":
    cli_entry(main, source="housekeeping.orphan_camp_report_cleanup")