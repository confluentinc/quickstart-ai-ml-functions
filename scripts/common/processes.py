"""Windows-safe helpers for running the Confluent CLI. Stdlib only."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys

WINDOWS = sys.platform == "win32"


def exe(name: str) -> str:
    """The program to put first in a subprocess argv for a tool found on PATH.

    Windows' CreateProcess finds `name.exe` on PATH but not `name.cmd` or `name.bat`, so a shim gets its full path
    (from shutil.which). A real .exe, and every tool elsewhere, keeps its bare name, which reads well in messages.
    """
    if WINDOWS:
        found = shutil.which(name)
        if found and found.lower().endswith((".cmd", ".bat")):
            return found
    return name


def cli_json(*args: str) -> object:
    """Run a confluent command with JSON output; return the parsed JSON, or None on any failure."""
    try:
        result = subprocess.run(
            [exe("confluent"), *args, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
        if result.returncode != 0:
            return None
        start = min((i for i in (result.stdout.find("["), result.stdout.find("{")) if i >= 0), default=0)
        return json.loads(result.stdout[start:])  # the CLI can print a notice before the JSON
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def signed_in_email() -> str:
    """The email the Confluent CLI is signed in with, read from its context name (login-<email>-<url>), or ""."""
    context = cli_json("context", "describe")
    name = context.get("name", "") if isinstance(context, dict) else ""
    match = re.fullmatch(r"login-(.+@.+?)-https?://.+", name)
    return match.group(1) if match else ""
