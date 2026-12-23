"""The primary dev-install CI jobs set up a pinned uv after their interpreter (#605)."""

from __future__ import annotations

from pathlib import Path
import re
from typing import Any

import yaml

WORKFLOW = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci-test.yml"
UV_JOBS = {"test", "quality"}


def _uses(steps: list[dict[str, Any]]) -> list[str]:
    return [str(step.get("uses", "")).partition("@")[0] for step in steps]


def test_uv_jobs_set_up_uv_after_checkout_and_the_target_interpreter() -> None:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]

    for name, job in jobs.items():
        steps = job["steps"]
        uses = _uses(steps)
        if "astral-sh/setup-uv" not in uses:
            assert name not in UV_JOBS, name
            continue
        assert name in UV_JOBS, name
        checkout, python, uv = (
            uses.index(action)
            for action in ("actions/checkout", "actions/setup-python", "astral-sh/setup-uv")
        )
        assert checkout < python < uv, name
        setup = steps[uv]["with"]
        assert re.fullmatch(r"\d+\.\d+\.\d+", str(setup["version"])), name
        assert setup["require-checksums"] is True, name
        assert setup["enable-cache"] is True, name
        assert setup["cache-dependency-glob"] == "pyproject.toml", name
        assert "cache" not in steps[python]["with"], name


def test_direct_installs_target_the_setup_python_interpreter() -> None:
    steps = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]["test"]["steps"]

    installs = [step["run"] for step in steps if "uv pip install" in step.get("run", "")]

    assert installs
    assert all('--python "$(command -v python)"' in run for run in installs)
