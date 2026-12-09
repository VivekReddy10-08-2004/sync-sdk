"""Record benchmark provenance without capturing credentials or runner env dumps."""

import argparse
import hashlib
import json
import os
import platform
import sqlite3
import subprocess
from datetime import UTC, datetime
from importlib.metadata import distributions
from pathlib import Path


def _field(path: str, prefix: str) -> str | None:
    try:
        return next(
            (
                line.split(":", 1)[1].strip()
                for line in Path(path).read_text().splitlines()
                if line.startswith(prefix)
            ),
            None,
        )
    except OSError:
        return None


def _git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args], stderr=subprocess.DEVNULL)


def _limit(name: str) -> str | None:
    try:
        return (Path("/sys/fs/cgroup") / name).read_text().strip()
    except OSError:
        return None


def _provenance() -> dict:
    try:
        commit = _git("rev-parse", "HEAD").decode().strip()
        status = _git("status", "--porcelain")
        digest = hashlib.sha256(_git("diff", "--binary", "HEAD"))
        for entry in sorted(
            _git("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")
        ):
            if not entry:
                continue
            path = Path(os.fsdecode(entry))
            if path.is_file() and not path.is_symlink():
                digest.update(entry + b"\0")
                digest.update(hashlib.sha256(path.read_bytes()).digest())
        return {
            "commit": commit,
            "dirty": bool(status),
            "changes_sha256": digest.hexdigest(),
        }
    except (OSError, subprocess.CalledProcessError):
        return {}


def collect_environment(services: dict[str, str] | None = None) -> dict:
    ci = os.getenv("GITHUB_ACTIONS") == "true"
    report = {
        "schema_version": 1,
        "recorded_at_utc": datetime.now(UTC).isoformat(),
        "measurement_origin": "github_actions_shared_runner"
        if ci
        else "local_user_space",
        "git": _provenance(),
        "hardware": {
            "cpu_model": _field("/proc/cpuinfo", "model name"),
            "logical_cpus": os.cpu_count(),
            "available_cpus": len(os.sched_getaffinity(0))
            if hasattr(os, "sched_getaffinity")
            else None,
            "memory_total": _field("/proc/meminfo", "MemTotal:"),
            "cgroup_cpu_max": _limit("cpu.max"),
            "cgroup_memory_max": _limit("memory.max"),
        },
        "software": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "packages": {
                dist.metadata["Name"]: dist.version for dist in distributions()
            },
            "services": services or {},
        },
    }
    if ci:
        report["github"] = {
            name: os.getenv(name)
            for name in (
                "GITHUB_REPOSITORY",
                "GITHUB_RUN_ID",
                "GITHUB_RUN_ATTEMPT",
                "GITHUB_JOB",
                "RUNNER_OS",
                "RUNNER_ARCH",
                "ImageOS",
                "ImageVersion",
            )
        }
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="Write to a file instead of stdout")
    parser.add_argument(
        "--service", action="append", default=[], metavar="NAME=VERSION"
    )
    args = parser.parse_args()
    services = dict(entry.split("=", 1) for entry in args.service)
    encoded = json.dumps(collect_environment(services), indent=2, sort_keys=True)
    if args.output is None:
        print(encoded)
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n")


if __name__ == "__main__":
    main()
