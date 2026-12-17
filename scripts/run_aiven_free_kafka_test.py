"""Run the Aiven Kafka-to-Bronze integration test from an interactive shell."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLI_VALUE = os.environ.get("DATABRICKS_CLI") or shutil.which("databricks")
CLI = Path(CLI_VALUE) if CLI_VALUE else None
PROFILE = os.environ.get("DATABRICKS_PROFILE", "FACTORYPULSE")
HOST = os.environ.get("DATABRICKS_HOST", "").strip()
KAFKA_BOOTSTRAP = os.environ.get("FACTORYPULSE_KAFKA_BOOTSTRAP", "").strip()
KAFKA_USERNAME = os.environ.get("FACTORYPULSE_KAFKA_USERNAME", "").strip()
ASSETS = os.environ.get(
    "FACTORYPULSE_VOLUME", "/Volumes/workspace/fp_integration_setup/assets"
).rstrip("/")
WHEEL = f"{ASSETS}/factorypulse-1.0.0-py3-none-any.whl"
FIXTURE = f"{ASSETS}/events.jsonl"


def run_cli(arguments: list[str], env: dict[str, str]) -> None:
    if CLI is None:
        raise FileNotFoundError(
            "Databricks CLI not found on PATH; set DATABRICKS_CLI to its executable path."
        )
    subprocess.run([str(CLI), *arguments], cwd=ROOT, env=env, check=True)


def main() -> None:
    if not sys.stdin.isatty():
        raise SystemExit("Run this script from an interactive PowerShell window.")
    if CLI is None or not CLI.is_file():
        raise FileNotFoundError(
            "Databricks CLI not found; put it on PATH or set DATABRICKS_CLI to its executable path."
        )
    missing = [
        name
        for name, value in (
            ("FACTORYPULSE_KAFKA_BOOTSTRAP", KAFKA_BOOTSTRAP),
            ("FACTORYPULSE_KAFKA_USERNAME", KAFKA_USERNAME),
        )
        if not value
    ]
    if missing:
        raise SystemExit("Set these environment variables before running: " + ", ".join(missing))

    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        str(path)
        for path in (
            ROOT / "src",
            ROOT / ".local-deps",
            ROOT / ".build-deps",
        )
    )

    profile = subprocess.run(
        [str(CLI), "auth", "describe", "--profile", PROFILE],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if profile.returncode:
        if not HOST:
            raise SystemExit(
                "Set DATABRICKS_HOST when a browser login is required for the selected profile."
            )
        print("Complete the Databricks browser sign-in; secure token storage stays enabled.")
        run_cli(
            [
                "auth",
                "login",
                "--profile",
                PROFILE,
                "--host",
                HOST,
                "--timeout",
                "5m",
                "--configure-cluster=false",
                "--configure-serverless=false",
            ],
            env,
        )

    run_cli(
        [
            "secrets",
            "put-secret",
            "factorypulse-kafka",
            "kafka-username",
            "--string-value",
            KAFKA_USERNAME,
            "--profile",
            PROFILE,
        ],
        env,
    )
    print(
        f"Enter the password for Aiven service user {KAFKA_USERNAME} "
        "at the Databricks secret prompt; do not put it in chat."
    )
    run_cli(
        [
            "secrets",
            "put-secret",
            "factorypulse-kafka",
            "kafka-password",
            "--profile",
            PROFILE,
        ],
        env,
    )

    subprocess.run(
        [sys.executable, "-m", "build", "--wheel"],
        cwd=ROOT,
        env=env,
        check=True,
    )
    wheel_file = ROOT / "dist" / "factorypulse-1.0.0-py3-none-any.whl"
    run_cli(
        [
            "fs",
            "cp",
            str(wheel_file),
            f"dbfs:{WHEEL}",
            "--overwrite",
            "--profile",
            PROFILE,
        ],
        env,
    )

    variables = [
        "--var",
        f"wheel_path={WHEEL}",
        "--var",
        f"input_path={FIXTURE}",
        "--var",
        f"kafka_bootstrap={KAFKA_BOOTSTRAP}",
        "--var",
        f"test_checkpoint={ASSETS}/checkpoints/factorypulse-release",
    ]
    run_cli(["bundle", "validate", "--target", "free", "--profile", PROFILE, *variables], env)
    run_cli(
        [
            "bundle",
            "deploy",
            "--target",
            "free",
            "--select",
            "jobs.aiven_kafka_bronze",
            "--profile",
            PROFILE,
            *variables,
        ],
        env,
    )
    print("Running the Free Edition Kafka-to-Bronze test...")
    run_cli(
        [
            "bundle",
            "run",
            "--target",
            "free",
            "--profile",
            PROFILE,
            *variables,
            "aiven_kafka_bronze",
        ],
        env,
    )


if __name__ == "__main__":
    main()
