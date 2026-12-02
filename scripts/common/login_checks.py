"""Confluent CLI login utilities with non-interactive auto-login from credentials.env.

Three layers:
  - `check_confluent_login()` — am I logged in right now?
  - `attempt_confluent_auto_login(creds)` — pipe CONFLUENT_EMAIL/CONFLUENT_PASSWORD
    into `confluent login --save`; returns True on success.
  - `ensure_confluent_login(creds=None)` — combines the two: check → auto-login →
    exit(1) with actionable instructions if both fail. Use this from deploy.py
    and the test conftest so they share one path.

`CONFLUENT_USERNAME` is accepted as a legacy alias for `CONFLUENT_EMAIL` so
existing local credentials.env files keep working.
"""

import getpass
import os
import re
import subprocess
import sys
from pathlib import Path

from dotenv import dotenv_values, set_key

from scripts.common.processes import exe
from scripts.common.ui import discard_typeahead

# The deploy scripts parse Confluent CLI output, which can change between major
# versions. Tested with 4.73.
SUPPORTED_CLI_MAJOR = 4


def check_confluent_cli_version() -> None:
    """Exit with upgrade instructions if the Confluent CLI is missing or too old; warn if it is newer than tested."""
    try:
        output = subprocess.run(
            [exe("confluent"), "version"], capture_output=True, text=True, encoding="utf-8", errors="replace"
        ).stdout
    except OSError:
        print("\nError: Confluent CLI not found.")
        print("  Mac:     brew install --cask confluent-cli")
        print("  Windows: winget install ConfluentInc.Confluent-CLI")
        sys.exit(1)

    match = re.search(r"Version:\s*v?(\d+)\.(\d+)\.(\d+)", output)
    if not match:
        print("Warning: could not read the Confluent CLI version; continuing.")
        return

    version = ".".join(match.groups())
    major = int(match.group(1))
    if major < SUPPORTED_CLI_MAJOR:
        print(f"\nError: Confluent CLI {version} is too old; this quickstart needs {SUPPORTED_CLI_MAJOR}.x.")
        print("  Mac:     brew upgrade --cask confluent-cli")
        print("  Windows: winget upgrade ConfluentInc.Confluent-CLI")
        sys.exit(1)
    if major > SUPPORTED_CLI_MAJOR:
        print(
            f"Warning: Confluent CLI {version} is newer than the tested {SUPPORTED_CLI_MAJOR}.x. "
            "If a step fails, install a 4.x release."
        )


def check_confluent_login() -> bool:
    """Return True if the Confluent CLI is currently authenticated."""
    try:
        result = subprocess.run(
            [exe("confluent"), "environment", "list"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        return result.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


LOGIN_TIMEOUT_SECONDS = 90


class LoginTimedOut(Exception):
    """`confluent login` waited for input it can't get (an MFA or SSO account)."""


def _run_login(email: str, password: str) -> subprocess.CompletedProcess:
    """Run `confluent login --save` with the credentials in env vars, never on argv or stdin.

    --save lets the CLI re-authenticate on its own when the session token expires. Raises
    subprocess.TimeoutExpired if the CLI waits for input it can't get (e.g. an MFA or SSO account).
    """
    env = {**os.environ, "CONFLUENT_CLOUD_EMAIL": email, "CONFLUENT_CLOUD_PASSWORD": password}
    return subprocess.run(
        [exe("confluent"), "login", "--save"],
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        env=env,
        encoding="utf-8",
        errors="replace",
        timeout=LOGIN_TIMEOUT_SECONDS,
    )


def _login_error(result: subprocess.CompletedProcess) -> str:
    """The CLI's own error message, on one line."""
    text = (getattr(result, "stderr", "") or "").strip() or (getattr(result, "stdout", "") or "").strip()
    return " ".join(text.split()) or f"exit code {result.returncode}"


def attempt_confluent_auto_login(creds: dict) -> bool:
    """Log in with CONFLUENT_EMAIL (or legacy CONFLUENT_USERNAME) + CONFLUENT_PASSWORD from creds; True on success."""
    email = creds.get("CONFLUENT_EMAIL") or creds.get("CONFLUENT_USERNAME")
    password = creds.get("CONFLUENT_PASSWORD")
    if not email or not password:
        return False
    print(f"Signing in to Confluent Cloud with the login saved in credentials.env (up to {LOGIN_TIMEOUT_SECONDS} s)...")
    try:
        result = _run_login(email, password)
    except subprocess.TimeoutExpired:
        print(f"  Auto-login timed out after {LOGIN_TIMEOUT_SECONDS}s (MFA or SSO account?).")
        raise LoginTimedOut from None
    except OSError:
        return False
    if result.returncode != 0:
        print(f"  Auto-login failed: {_login_error(result)}")
        return False
    return check_confluent_login()


def prompt_and_save_login(creds_file: Path, creds: dict) -> bool:
    """Ask for the Confluent Cloud email and password, log in, and save them to credentials.env for auto-login.

    Saves only after a login succeeds, so a typo is never stored. Returns True if logged in, False if the user
    skipped (Enter at the email prompt, e.g. SSO accounts) or ran out of attempts.
    """
    print("\nSign in to Confluent Cloud (SSO accounts: press Enter, run `confluent login`, then deploy again).")
    for attempt in range(3):
        discard_typeahead()
        email = input("  Email (Enter to skip): ").strip()
        if not email:
            return False
        password = getpass.getpass("  Password: ")
        print(f"  Signing in (up to {LOGIN_TIMEOUT_SECONDS} s)...")
        try:
            result = _run_login(email, password)
        except subprocess.TimeoutExpired:
            print(f"  No answer from `confluent login` after {LOGIN_TIMEOUT_SECONDS}s.")
            print("  MFA or SSO account? Run `confluent login` yourself, then deploy again.")
            return False
        except OSError as e:
            print(f"  Couldn't run the Confluent CLI: {e}")
            return False
        ok = result.returncode == 0 and check_confluent_login()
        if not ok:
            print(f"  {_login_error(result)}")
        if ok:
            Path(creds_file).touch(exist_ok=True)  # set_key needs the file to exist
            set_key(str(creds_file), "CONFLUENT_EMAIL", email)
            set_key(str(creds_file), "CONFLUENT_PASSWORD", password)
            creds["CONFLUENT_EMAIL"], creds["CONFLUENT_PASSWORD"] = email, password
            print("  ✓ Logged in and saved to credentials.env.")
            return True
        remaining = 2 - attempt
        print(f"  Login failed. {remaining} attempt(s) left." if remaining else "  Login failed.")
    return False


def ensure_confluent_login(
    creds: dict | None = None, creds_file: Path | None = None, interactive: bool = False
) -> None:
    """Check CLI login → auto-login from saved creds → (interactive) ask for the login → exit(1) with instructions."""
    if check_confluent_login():
        return
    if creds is None:
        default_file = Path(__file__).parent.parent.parent / "credentials.env"
        creds = dotenv_values(default_file, interpolate=False) if default_file.exists() else {}
    try:
        if attempt_confluent_auto_login(creds):
            return
        timed_out = False
    except LoginTimedOut:
        timed_out = True  # asking for the password again would just time out again
    if interactive and creds_file and not timed_out:
        if creds.get("CONFLUENT_EMAIL"):
            print("  The Confluent Cloud login saved in credentials.env no longer works.")
        if prompt_and_save_login(creds_file, creds):
            return
    print("\nError: Not logged into Confluent Cloud.")
    print("Please run: confluent login")
    print("  (SSO accounts: finish signing in in the browser; add --no-browser on a remote machine)")
    sys.exit(1)
