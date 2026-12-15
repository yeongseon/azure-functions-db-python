"""Exercise the real Make command graph without installing project dependencies."""

from pathlib import Path
import re
import shutil
import subprocess

import pytest


@pytest.mark.skipif(shutil.which("make") is None, reason="make is unavailable")
def test_check_uses_existing_hatch_without_bootstrap_installs(tmp_path: Path) -> None:
    # Given an executable Hatch shim and the repository's actual Makefile.
    root = Path(__file__).resolve().parents[1]
    shutil.copyfile(root / "Makefile", tmp_path / "Makefile")
    hatch = tmp_path / "hatch"
    hatch.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> commands\n')
    hatch.chmod(0o755)

    # When the contributor runs the complete lint/type-check entry point.
    result = subprocess.run(
        ["make", "check", f"HATCH={hatch}", "UV=false"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    # Then no installer runs and mypy is reached through exactly one Hatch command.
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "commands").read_text().splitlines() == ["run lint"]


@pytest.mark.skipif(shutil.which("make") is None, reason="make is unavailable")
def test_missing_hatch_bootstraps_once_without_upgrading_pip(tmp_path: Path) -> None:
    # Given a venv directory whose Hatch executable is missing.
    root = Path(__file__).resolve().parents[1]
    shutil.copyfile(root / "Makefile", tmp_path / "Makefile")
    venv = tmp_path / "venv"
    venv.mkdir()
    python = venv / "bin" / "python"
    python.parent.mkdir()
    python.symlink_to(shutil.which("python3") or "/usr/bin/python3")
    hatch = venv / "hatch"
    installer = tmp_path / "installer"
    installer.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> installs\n'
        f"printf '#!/bin/sh\\nexit 0\\n' > '{hatch}'\n"
        f"chmod +x '{hatch}'\n"
    )
    installer.chmod(0o755)
    command = ["make", "lint", f"VENV_DIR={venv}", f"HATCH={hatch}", f"UV={installer}"]

    # When two normal quality commands encounter that environment in sequence.
    first = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, check=False)
    second = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, check=False)

    # Then only the first command installs Hatch into that venv's interpreter, with no upgrade.
    assert first.returncode == second.returncode == 0, first.stderr + second.stderr
    (install,) = (tmp_path / "installs").read_text().splitlines()
    assert re.fullmatch(rf"pip install --python {re.escape(str(python))} hatch", install)


@pytest.mark.skipif(shutil.which("make") is None, reason="make is unavailable")
def test_fresh_bootstrap_builds_the_venv_from_the_bootstrap_interpreter() -> None:
    # Given a fresh checkout, the interpreter that builds .venv is BOOTSTRAP_PYTHON; PYTHON stays
    # the interpreter inside the venv and is only used after it exists.
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        ["make", "-n", "bootstrap", "VENV_DIR=fresh-venv", "BOOTSTRAP_PYTHON=sentinel"],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )

    # Then uv creates the venv from the sentinel and installs Hatch into the venv interpreter.
    assert re.search(r'"?uv"? venv\b.*--python "?sentinel"? "?fresh-venv"?', result.stdout)
    assert re.search(
        r'"?uv"? pip install\b.*--python "?fresh-venv/bin/python"? hatch', result.stdout
    )


@pytest.mark.skipif(shutil.which("make") is None, reason="make is unavailable")
@pytest.mark.parametrize("hatch_is_directory", [False, True])
def test_bootstrap_without_uv_fails_clearly_before_creating_anything(
    tmp_path: Path, hatch_is_directory: bool
) -> None:
    # Given a checkout with no usable Hatch and no uv.
    root = Path(__file__).resolve().parents[1]
    shutil.copyfile(root / "Makefile", tmp_path / "Makefile")

    if hatch_is_directory:
        (tmp_path / ".venv" / "bin" / "hatch").mkdir(parents=True)
    before = sorted(tmp_path.rglob("*"))

    # When bootstrap runs with an unresolvable uv.
    result = subprocess.run(
        ["make", "bootstrap", "UV=uv-that-does-not-exist"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    # Then it stops with an actionable message and leaves no environment behind.
    assert result.returncode != 0
    assert "uv is required" in result.stderr
    assert sorted(tmp_path.rglob("*")) == before
