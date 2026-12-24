"""What this process holds, by the system's own count."""

import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional


def _run(*command: str) -> str:
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


def _windows(what: str) -> int:
    asked = f"(Get-Process -Id {os.getpid()}).{what}"
    return int(_run("powershell", "-NoProfile", "-Command", asked))


def threads() -> int:
    if sys.platform == "linux":
        return len(os.listdir("/proc/self/task"))
    if sys.platform == "darwin":
        return len(_run("ps", "-M", "-p", str(os.getpid())).splitlines()) - 1
    return _windows("Threads.Count")


def held() -> int:
    """MiB of memory. macOS counts what it was given back in the resident size until it needs it,
    so there this is the process's footprint."""
    if sys.platform == "linux":
        pages = int(Path("/proc/self/statm").read_text().split()[1])
        return pages * os.sysconf("SC_PAGESIZE") >> 20
    if sys.platform == "darwin":
        found = re.search(r"Footprint: (\d+) (\w+)", _run("footprint", str(os.getpid())))
        assert found
        return int(float(found[1]) * {"KB": 2**-10, "MB": 1, "GB": 2**10}[found[2]])
    return _windows("WorkingSet64") >> 20


def parquet_files() -> Optional[int]:
    """How many are open, or `None` where the system does not say."""
    if sys.platform == "linux":
        files = [Path("/proc/self/fd", fd) for fd in os.listdir("/proc/self/fd")]
        return sum(os.readlink(file).endswith(".parquet") for file in files if file.is_symlink())
    if sys.platform == "darwin":
        lines = _run("lsof", "-p", str(os.getpid())).splitlines()
        return sum(line.endswith(".parquet") for line in lines)
    return None


def within(seconds: float, done: Callable[[], bool], every: float = 0.02) -> bool:
    """Wait until `done` holds, for `seconds` at most: whether it does. It is asked `every` so long."""
    until = time.monotonic() + seconds
    while not done():
        if time.monotonic() > until:
            return False
        time.sleep(every)
    return True


def assert_quiet(idle: int) -> None:
    """Nothing of a query is left: neither its threads nor its files."""
    assert within(5, lambda: threads() <= idle), f"{threads()} threads, {idle} before"
    assert not parquet_files()
