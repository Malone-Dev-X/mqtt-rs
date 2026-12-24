"""Observe Linux test children without racing their final process reaping."""

from pathlib import Path


def running(pid):
    try:
        return Path(f'/proc/{pid}/stat').read_text().split()[2] != 'Z'
    except (FileNotFoundError, ProcessLookupError):
        # The kernel can reap a process between opening and reading its stat file.
        return False
