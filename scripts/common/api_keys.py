"""Create or reuse the Cloud API key that Terraform deploys with."""

import base64
import http.client
import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from dotenv import dotenv_values, set_key, unset_key

from scripts.common.credentials import generate_confluent_api_keys
from scripts.common.processes import cli_json, exe
from scripts.common.ui import prompt_with_default

API_KEY, API_SECRET = "TF_VAR_confluent_cloud_api_key", "TF_VAR_confluent_cloud_api_secret"
IAM_API_KEYS = "https://api.confluent.cloud/iam/v2/api-keys/"
DEPLOY_SUFFIX = " deploy key"  # the only marker that a key is safe to delete


def mask(value: str) -> str:
    """The first 4 characters then ****, so a secret can be printed safely."""
    return value[:4] + "****" if value else ""


def key_in_signed_in_account(key: str) -> bool:
    """Whether the Confluent CLI's signed-in account can see this API key.

    Only "forbidden" or "not found" means it can't. Any other failure (a network blip, a timeout) stops deploy:
    replacing the key then would leave the old one behind, where destroy can no longer delete it.
    """
    try:
        result = subprocess.run(
            [exe("confluent"), "api-key", "describe", key, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
    except (OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"Couldn't check your saved API key ({exc}). Check your connection and rerun `uv run deploy`.")
    if result.returncode == 0:
        return True
    error = (result.stderr or "").strip()
    if any(word in error.lower() for word in ("forbidden", "not found", "does not exist")):
        return False
    first_line = error.splitlines()[0] if error else f"exit code {result.returncode}"
    sys.exit(f"Couldn't check your saved API key ({first_line}). Check your connection and rerun `uv run deploy`.")


def cloud_api_key(creds: dict, deployed: bool, email: str) -> tuple[str, str]:
    """The saved Cloud API key, or a new one owned by the signed-in user. Asks only when creating one fails.

    Reusing it keeps keys from piling up (Confluent allows 10 per user; a full destroy deletes it). A saved key
    the signed-in account can't see is replaced, unless this folder has a deployment from another account:
    it needs its own key, so deploy stops instead.
    """
    key = (creds.get("TF_VAR_confluent_cloud_api_key") or "").strip()
    secret = (creds.get("TF_VAR_confluent_cloud_api_secret") or "").strip()
    if key and secret:
        if key_in_signed_in_account(key):
            print("✓ Using your saved API key")
            return key, secret
        owner = (creds.get("CONFLUENT_DEPLOYED_AS") or "").strip()
        if deployed:
            if owner and email and owner.casefold() != email.casefold():
                sys.exit(
                    f"This folder has a deployment from another Confluent account ({owner}). "
                    "Sign in to that account with `confluent login`, or run `uv run destroy` first."
                )
            if not (owner and email and owner.casefold() == email.casefold()):
                sys.exit(
                    "This folder has a deployment, and its saved API key no longer works. "
                    "Sign in to the Confluent account that deployed it (`confluent login`), "
                    "or run `uv run destroy` first. If you are signed in to that account and the key was deleted, "
                    "delete the TF_VAR_confluent_cloud_api_key and TF_VAR_confluent_cloud_api_secret lines "
                    "in credentials.env and rerun."
                )
        print(
            f"Your saved API key {key} isn't in this Confluent account; creating a new one. "
            f"If it still exists, delete it with `confluent api-key delete {key}` while signed in to its account."
        )
    key, secret = generate_confluent_api_keys()
    if key and secret:
        return key, secret
    print("✗ Could not create an API key; enter an existing OrganizationAdmin or EnvironmentAdmin key.")
    return (
        prompt_with_default("Confluent Cloud API Key", ""),
        prompt_with_default("Confluent Cloud API Secret", "", secret=True),
    )


def iam_api_key(method: str, key: str, secret: str) -> tuple[int | None, dict]:
    """Call Confluent's IAM API on this key, authenticated as the key itself. (status, body); None if unreachable."""
    request = urllib.request.Request(
        IAM_API_KEYS + urllib.parse.quote(key),
        method=method,
        headers={"Authorization": "Basic " + base64.b64encode(f"{key}:{secret}".encode()).decode()},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read()
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        return exc.code, {}
    except (OSError, ValueError, http.client.HTTPException):  # HTTPException: e.g. a proxy cutting the reply short
        return None, {}


def edit_env(creds_file: Path, changes: dict[str, str | None]) -> bool:
    """Set (a value) or remove (None) keys in credentials.env, retrying a file another program holds open."""
    for attempt in range(3):
        try:
            present = dotenv_values(str(creds_file), interpolate=False) if creds_file.exists() else {}
            for name, value in changes.items():
                if value is None:
                    if name in present:  # a retry skips what's already gone
                        unset_key(str(creds_file), name)
                else:
                    set_key(str(creds_file), name, value)
            return True
        except OSError:
            time.sleep(0.5 * (attempt + 1))
    print(
        f"⚠ credentials.env is busy (another program has it open). Update or remove these lines: {', '.join(changes)}"
    )
    return False


def _say_kept(key: str) -> None:
    print(
        f"Kept API key {key} (not created by deploy). "
        f"Delete it with `confluent api-key delete {key}` if you no longer need it."
    )


def _forget_deploy_key(creds_file: Path) -> None:
    print("✓ Deleted the deploy API key")
    edit_env(creds_file, {API_KEY: None, API_SECRET: None})


def delete_deploy_key(creds_file: Path) -> None:
    """Delete the Cloud API key deploy created, once Terraform is done with it. A key without the deploy description
    (typed in, or from an older setup) is kept.

    The key deletes itself through Confluent's API. If that can't (unreachable, or the key is rejected), the
    signed-in CLI tries, and says how to delete it by hand if it can't either.
    """
    saved = dotenv_values(str(creds_file), interpolate=False) if creds_file.exists() else {}
    key = (saved.get(API_KEY) or "").strip()
    secret = (saved.get(API_SECRET) or "").strip()
    if not key:
        return
    status, body = iam_api_key("GET", key, secret) if secret else (None, {})
    if status == 200:
        if not str((body.get("spec") or {}).get("description", "")).endswith(DEPLOY_SUFFIX):
            _say_kept(key)
            return
        if iam_api_key("DELETE", key, secret)[0] in (200, 202, 204):
            _forget_deploy_key(creds_file)
            return
    _delete_deploy_key_with_cli(creds_file, key)


def _delete_deploy_key_with_cli(creds_file: Path, key: str) -> None:
    """The fallback: delete the deploy key as the signed-in CLI user."""
    described = cli_json("api-key", "describe", key)
    if isinstance(described, list):
        described = described[0] if described else None
    if not isinstance(described, dict):  # another account is signed in, or the CLI failed
        print(
            f"⚠ Couldn't check the deploy API key {key}. If it's still there, delete it with "
            f"`confluent api-key delete {key}` while signed in to the account that deployed."
        )
        return
    if not str(described.get("description", "")).endswith(DEPLOY_SUFFIX):
        _say_kept(key)
        return
    result = subprocess.run(
        [exe("confluent"), "api-key", "delete", key, "--force"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        print(f"⚠ Couldn't delete the deploy API key {key}. Delete it with `confluent api-key delete {key}`.")
        return
    _forget_deploy_key(creds_file)
