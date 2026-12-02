"""
Credential loading and management utilities.

Provides functions for:
- Loading credentials from credentials.env files
- Generating Confluent Cloud API keys via CLI
"""

import json
import shutil
import subprocess
from pathlib import Path

from dotenv import dotenv_values

from scripts.common.processes import exe

# Destroy deletes only keys whose description ends with " deploy key".
DEPLOY_KEY_DESCRIPTION = "confluent-ai-ml deploy key"


def load_or_create_credentials_file(root: Path) -> tuple[Path, dict[str, str]]:
    """
    Load existing credentials.env or create from example.

    Args:
        root: Project root directory

    Returns:
        Tuple of (credentials file path, credentials dictionary)
    """
    creds_file = root / "credentials.env"
    example_file = root / "credentials.env.example"

    if creds_file.exists():
        return creds_file, dotenv_values(creds_file, interpolate=False)

    if example_file.exists():
        shutil.copy(example_file, creds_file)
        example_file.unlink()
        print(f"\nCreated {creds_file} from example template.")
    else:
        creds_file.touch()
        print(f"\nCreated new {creds_file}.")

    return creds_file, {}


def generate_confluent_api_keys() -> tuple[str | None, str | None]:
    """Create a Cloud API key owned by the user signed in to the Confluent CLI.

    They need OrganizationAdmin, or EnvironmentAdmin in an existing environment.

    Not a service account's key: Tableflow can't assume the IAM role of a provider integration that a
    service account's key created, and Terraform creates it with this key.
    Returns (api_key, api_secret), or (None, None) if the CLI fails.
    """
    try:
        result = subprocess.run(
            [
                exe("confluent"),
                "api-key",
                "create",
                "--resource",
                "cloud",
                "--description",
                DEPLOY_KEY_DESCRIPTION,
                "-o",
                "json",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Error creating the API key: {exc}")
        return None, None
    if result.returncode != 0:
        if "api keys per user" in result.stderr.lower():  # Confluent allows 10 Cloud API keys per user
            print(
                "You have the most Confluent Cloud API keys allowed. Delete one you no longer use, "
                "then rerun `uv run deploy`:\n  confluent api-key list --current-user\n  confluent api-key delete <key>"
            )
        else:
            print(f"Error creating the API key: {result.stderr.strip()}")
        return None, None
    try:
        key = json.loads(result.stdout[result.stdout.index("{") :])  # the CLI can print a notice first
    except ValueError:
        print("Error: couldn't read the new API key from the Confluent CLI.")
        return None, None
    print("✓ API key created")
    return key.get("api_key"), key.get("api_secret")
