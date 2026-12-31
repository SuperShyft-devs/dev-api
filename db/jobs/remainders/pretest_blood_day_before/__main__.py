from __future__ import annotations

from db.jobs._runtime import cli_entry
from db.jobs.remainders.pretest_blood_day_before.command import main

if __name__ == "__main__":
    cli_entry(main, source="remainders.pretest_blood_day_before")
