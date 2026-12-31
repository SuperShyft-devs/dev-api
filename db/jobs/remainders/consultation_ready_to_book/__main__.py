from __future__ import annotations

from db.jobs._runtime import cli_entry
from db.jobs.remainders.consultation_ready_to_book.command import main

if __name__ == "__main__":
    cli_entry(main, source="remainders.consultation_ready_to_book")
