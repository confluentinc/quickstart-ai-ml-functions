#!/usr/bin/env python3
"""
Simple deployment script for Confluent ML Functions quickstart.
Uses credentials from credentials.env and deploys via Terraform.

IMPORTANT: Interactive mode always uses hardcoded regions:
- AWS: us-east-1
- Azure: eastus2

Testing mode (--testing flag) respects the region in credentials.env,
allowing developers to override the default regions if needed.
"""

import argparse
import os
import sys

from dotenv import dotenv_values, set_key

from scripts.common.api_keys import cloud_api_key, mask
from scripts.common.credentials import load_or_create_credentials_file
from scripts.common.login_checks import check_confluent_cli_version, ensure_confluent_login
from scripts.common.processes import signed_in_email
from scripts.common.terraform import get_project_root, run_terraform_output
from scripts.common.terraform_runner import run_terraform
from scripts.common.tfvars import write_tfvars_for_deployment
from scripts.common.ui import prompt_choice

# Valid cloud regions
AWS_REGIONS = [
    "us-east-1",
    "us-west-2",
    "sa-east-1",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-south-1",
    "ap-east-1",
    "ap-northeast-1",
    "ap-northeast-2",
]

ALL_LABS = ["lab1", "lab2", "lab3", "lab4", "lab5", "lab6", "lab7"]
# Labs that use Early Access AI functions, available on AWS only: deploy doesn't ask for a cloud.
AWS_ONLY_LABS = {"lab4", "lab5", "lab6", "lab7"}

AZURE_REGIONS = [
    "eastus2",
    "westus",
    "canadacentral",
    "northeurope",
    "westeurope",
    "eastasia",
    "centralindia",
]

LAB_NAMES = {
    "lab1": "Lab 1: CNC predictive maintenance",
    "lab2": "Lab 2: Payment fraud detection",
    "lab3": "Lab 3: Network capacity forecasting",
    "lab4": "Lab 4: Transformer forecasting (Early Access)",
    "lab5": "Lab 5: Grid feeder fault detection (Early Access)",
    "lab6": "Lab 6: Support chat PII redaction (Early Access)",
    "lab7": "Lab 7: Realtime sentiment analysis (Early Access)",
}

SECRET_MARKERS = ("SECRET", "PASSWORD", "API_KEY")


def choose_labs(requested: str | None) -> list[str]:
    """The labs to deploy: the one named on the command line, else one menu pick (All labs or a single lab)."""
    if requested:
        return [requested]
    options = ["All labs", *(LAB_NAMES.get(lab, lab) for lab in ALL_LABS)]
    choice = prompt_choice("Which labs do you want to deploy?", options)
    if choice == options[0]:
        return list(ALL_LABS)
    return [ALL_LABS[options.index(choice) - 1]]


def summary_lines(creds: dict) -> list[str]:
    """One "KEY: value" line per set credential, with secrets masked to their first 4 characters."""
    lines = []
    for key, value in sorted(creds.items()):
        if value:
            shown = mask(value) if any(marker in key.upper() for marker in SECRET_MARKERS) else value
            lines.append(f"{key}: {shown}")
    return lines


def run_post_deploy(env: str) -> bool:
    """Lab-specific setup that has to happen after Terraform (e.g. loading data)."""
    # Labs 4 and 5 stream a real dataset, so load its history now; attendees go straight to the SQL.
    if env == "lab4":
        from scripts.lab4.stream import backfill_for_deploy

        label = "Lab 4 transformer"
    elif env == "lab5":
        from scripts.lab5.stream import backfill_for_deploy

        label = "Lab 5 feeder zone"
    else:
        return True

    print(f"\nLoading {label} history...")
    try:
        backfill_for_deploy()
    except Exception as e:
        print(f"Error loading {label} data: {e}")
        print("Fix the error above, then run deploy again.")
        return False
    return True


def main() -> None:
    """Main entry point for deploy."""
    if hasattr(sys.stdout, "reconfigure"):  # a redirected stdout on Windows can't encode ✓/✗
        sys.stdout.reconfigure(errors="replace")
        sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description="Simple deployment tool for Confluent ML functions")
    parser.add_argument(
        "--testing",
        action="store_true",
        help="Non-interactive mode using credentials.env (for automated testing)",
    )
    parser.add_argument(
        "lab",
        nargs="?",
        choices=ALL_LABS,
        help="Lab to deploy (e.g. 'lab2'). Omit to pick from a menu.",
    )
    args = parser.parse_args()

    print("=== Simple Deployment Tool ===\n")
    if args.testing:
        print("Running in TESTING mode (non-interactive)\n")

    root = get_project_root()
    print(f"Project root: {root}")

    check_confluent_cli_version()

    # TESTING MODE: Load credentials from credentials.env and skip all prompts
    if args.testing:
        _, creds = load_or_create_credentials_file(root)

        # Extract values from .env (ensure cloud provider is lowercase)
        cloud = creds.get("TF_VAR_cloud_provider", "").lower()
        region = creds.get("TF_VAR_cloud_region", "")
        labs = [args.lab] if args.lab else ALL_LABS
        envs_to_deploy = ["core", *labs]

        # Build environment variables for Terraform
        env_vars = {
            "TF_VAR_confluent_cloud_api_key": creds.get("TF_VAR_confluent_cloud_api_key", ""),
            "TF_VAR_confluent_cloud_api_secret": creds.get("TF_VAR_confluent_cloud_api_secret", ""),
            "TF_VAR_cloud_region": region,
            "TF_VAR_cloud_provider": cloud,
        }

        print("✓ Credentials loaded from credentials.env")
        print(f"  Cloud: {cloud}")
        print(f"  Region: {region}")
        print(f"  Deploying: {', '.join(labs)}")
        print()

        # Write terraform.tfvars files
        write_tfvars_for_deployment(root, cloud, region, creds, envs_to_deploy)

        # Load into environment
        for key, value in env_vars.items():
            os.environ[key] = value

    # INTERACTIVE MODE: Original flow
    else:
        # Step 0: Confluent CLI login: current session, else the saved login, else ask (and save) it
        creds_file, creds = load_or_create_credentials_file(root)
        ensure_confluent_login(creds, creds_file, interactive=True)
        print("✓ Confluent CLI logged in")

        # Step 1: Pick what to deploy
        email = signed_in_email()
        if email:
            print(f"Signed in as {email}")
        labs = choose_labs(args.lab)
        envs_to_deploy = ["core", *labs]

        # Step 2: Cloud and region (hardcoded for simplicity). The Early Access labs run on AWS only.
        if any(lab in AWS_ONLY_LABS for lab in labs):
            cloud = "aws"
        else:
            cloud = prompt_choice("Select cloud provider:", ["aws", "azure"])
        region = "us-east-1" if cloud == "aws" else "eastus2"
        print(f"Using {cloud} ({region})")

        # Step 4: Cloud API key (reused, or created for the signed-in user)
        deployed = (root / "terraform" / "core" / "terraform.tfstate").exists()
        api_key, api_secret = cloud_api_key(creds, deployed, email)
        set_key(creds_file, "TF_VAR_confluent_cloud_api_key", api_key)
        set_key(creds_file, "TF_VAR_confluent_cloud_api_secret", api_secret)

        # Set cloud region and cloud provider
        set_key(creds_file, "TF_VAR_cloud_region", region)
        set_key(creds_file, "TF_VAR_cloud_provider", cloud)

        print()

        # Step 6: Show all credentials and confirm
        print("\n--- Configuration Summary ---")
        final_creds = dotenv_values(creds_file, interpolate=False)
        for line in summary_lines(final_creds):
            print(line)

        print(f"\nCloud: {cloud}")
        print(f"Region: {region}")
        print(f"Deploying: {', '.join(envs_to_deploy)}")

        confirm = input("\nReady to deploy? (y/n): ").strip().lower()
        if confirm != "y":
            print("Deployment cancelled.")
            sys.exit(0)
        if email:
            set_key(creds_file, "CONFLUENT_DEPLOYED_AS", email)

        # Step 6.5: Write terraform.tfvars files
        print()
        write_tfvars_for_deployment(root, cloud, region, final_creds, envs_to_deploy)

        # Step 7: Load credentials into environment and deploy
        for key, value in final_creds.items():
            if value and key.startswith("TF_VAR_"):  # Terraform needs only these; keep the password private
                os.environ[key] = value

    print("\n=== Starting Deployment ===")
    for env in envs_to_deploy:
        env_path = root / "terraform" / env
        if not env_path.exists():
            print(f"Warning: {env_path} does not exist, skipping.")
            continue

        if not run_terraform(env_path):
            print(f"\nDeployment failed at {env}. Stopping.")
            sys.exit(1)

        if not run_post_deploy(env):
            print(f"\nDeployment failed while preparing {env} data. Stopping.")
            sys.exit(1)

    print("\n✓ All deployments completed successfully!")

    # Display the environment name
    try:
        core_state_path = root / "terraform" / "core" / "terraform.tfstate"
        if core_state_path.exists():
            core_outputs = run_terraform_output(core_state_path)
            if "confluent_environment_display_name" in core_outputs:
                env_name = core_outputs["confluent_environment_display_name"]
                print(f"\nEnvironment name: {env_name}")
            if "confluent_kafka_cluster_display_name" in core_outputs:
                print(f"Cluster name: {core_outputs['confluent_kafka_cluster_display_name']}")
    except Exception as e:
        # Don't fail deployment if we can't read the environment name
        print(f"\n⚠ Could not read environment name: {e}")


if __name__ == "__main__":
    main()
