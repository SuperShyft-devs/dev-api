from __future__ import annotations

from db.jobs._runtime import cli_entry
from db.jobs.remainders.booking_guide.command import main

if __name__ == "__main__":
    cli_entry(main, source="remainders.booking_guide")
