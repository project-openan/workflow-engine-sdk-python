# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Keep tag validation compatible with the package's dynamic version."""

import subprocess
import sys
import tomllib
from pathlib import Path


def test_release_reads_the_dynamic_package_version():
    workflow = Path(__file__).resolve().parents[1] / ".github/workflows/release.yml"
    line = next(
        line for line in workflow.read_text().splitlines() if "PROJECT_VERSION=" in line
    )
    code = line.split("python -c '", 1)[1].split("'", 1)[0]
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    from workflow_engine import __version__

    assert result.stdout.strip() == __version__


def test_sdist_ships_only_the_package():
    """examples/ and samples/ are test material and must stay out of the sdist."""
    root = Path(__file__).resolve().parents[1]
    manifest = (root / "MANIFEST.in").read_text(encoding="utf-8")
    assert "recursive-include examples" not in manifest
    assert "prune examples" in manifest
    assert "prune samples" in manifest
    assert "prune tests" in manifest
    pyproject = (root / "pyproject.toml").read_text(encoding="utf-8")
    assert 'include = ["workflow_engine*"]' in pyproject

def test_release_licensing_uses_the_full_text_and_preserves_attribution():
    root = Path(__file__).resolve().parents[1]
    license_text = (root / "LICENSE").read_text(encoding="utf-8")
    assert "TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION" in license_text
    assert "END OF TERMS AND CONDITIONS" in license_text
    assert "Copyright 2026 Huawei Technologies Co., Ltd." in (root / "NOTICE").read_text(encoding="utf-8")
    config = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    assert set(config["project"]["license-files"]) == {"LICENSE", "NOTICE"}


def test_build_floor_supports_license_metadata():
    from packaging.requirements import Requirement
    from packaging.version import Version

    root = Path(__file__).resolve().parents[1]
    config = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    backend = Requirement(config["build-system"]["requires"][0])
    assert backend.name == "setuptools"
    assert Version("77.0.3") in backend.specifier
    assert Version("76.9") not in backend.specifier


def test_sample_dependencies_include_the_a2a_http_server():
    from packaging.requirements import Requirement

    root = Path(__file__).resolve().parents[1]
    config = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    requirements = [Requirement(entry) for entry in config["project"]["optional-dependencies"]["samples"]]
    assert any(req.name == "a2a-sdk" and "http-server" in req.extras for req in requirements)


def test_type_marker_is_present():
    root = Path(__file__).resolve().parents[1]
    assert (root / "workflow_engine" / "py.typed").read_bytes() == b""
