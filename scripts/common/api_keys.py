"""Create or reuse the Cloud API key that Terraform deploys with."""

import subprocess
import sys

from scripts.common.credentials import generate_confluent_api_keys
from scripts.common.processes import exe
from scripts.common.ui import prompt_with_default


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
        if deployed and owner and owner != email:
            sys.exit(
                f"This folder has a deployment from another Confluent account ({owner}). "
                "Sign in to that account with `confluent login`, or run `uv run destroy` first."
            )
        print(f"Your saved API key {mask(key)} isn't in this Confluent account; creating a new one.")
    key, secret = generate_confluent_api_keys()
    if key and secret:
        return key, secret
    print("✗ Could not create an API key; enter an existing OrganizationAdmin or EnvironmentAdmin key.")
    return (
        prompt_with_default("Confluent Cloud API Key", ""),
        prompt_with_default("Confluent Cloud API Secret", ""),
    )
