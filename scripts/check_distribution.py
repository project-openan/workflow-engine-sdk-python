# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Check release archives and run the SDK from an installed wheel."""

from __future__ import annotations

import argparse
import os
import subprocess
import tarfile
import tempfile
import venv
import zipfile
from collections.abc import Callable
from email.parser import BytesParser
from pathlib import Path, PurePosixPath


ROOT = Path(__file__).resolve().parents[1]
REQUIRED_PACKAGE_FILES = {"workflow_engine/__init__.py", "workflow_engine/py.typed"}
EXCLUDED_DIRECTORIES = {"tests", "samples", "examples"}


def check_archive(
    artifact: Path, files: set[str], read: Callable[[str], bytes],
    license_prefix: str, metadata_path: str,
) -> None:
    missing = REQUIRED_PACKAGE_FILES - files
    if missing:
        raise ValueError(f"{artifact.name}: missing {', '.join(sorted(missing))}")
    excluded = {PurePosixPath(name).parts[0] for name in files} & EXCLUDED_DIRECTORIES
    if excluded:
        raise ValueError(f"{artifact.name}: unexpected directories {', '.join(sorted(excluded))}")
    metadata = BytesParser().parsebytes(read(metadata_path))
    if metadata.get("License-Expression") != "Apache-2.0":
        raise ValueError(f"{artifact.name}: missing Apache-2.0 license expression")
    for name in ("LICENSE", "NOTICE"):
        target = f"{license_prefix}{name}"
        expected = (ROOT / name).read_text(encoding="utf-8")
        if target not in files or read(target).decode("utf-8").replace("\r\n", "\n") != expected:
            raise ValueError(f"{artifact.name}: missing or changed {target}")


def check_sdist(sdist: Path) -> None:
    with tarfile.open(sdist) as archive:
        members = [member for member in archive.getmembers() if member.isfile()]
        files = {member.name.partition("/")[2]: member for member in members}

        def read(name: str) -> bytes:
            with archive.extractfile(files[name]) as stream:
                return stream.read()

        check_archive(sdist, set(files), read, "", "PKG-INFO")


def check_wheel(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as archive:
        files = set(archive.namelist())
        (metadata_path,) = [name for name in files if name.endswith(".dist-info/METADATA")]
        prefix = metadata_path.removesuffix("METADATA") + "licenses/"
        check_archive(wheel, files, archive.read, prefix, metadata_path)


def smoke_wheel(wheel: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="workflow-engine-wheel-") as directory:
        work = Path(directory)
        environment = work / "venv"
        venv.EnvBuilder(with_pip=True).create(environment)
        python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        subprocess.run([python, "-I", "-m", "pip", "install", wheel], cwd=work, check=True)
        subprocess.run([python, "-I", "-m", "pip", "check"], cwd=work, check=True)
        subprocess.run([python, "-I", ROOT / "scripts/verify_sdk.py"], cwd=work, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dist", type=Path, help="directory containing the sdist and wheel")
    args = parser.parse_args()
    dist = args.dist.resolve()
    sdists = sorted(dist.glob("*.tar.gz"))
    wheels = sorted(dist.glob("*.whl"))
    if len(sdists) != 1 or len(wheels) != 1:
        parser.error(f"expected one sdist and one wheel in {dist}")
    check_sdist(sdists[0])
    check_wheel(wheels[0])
    smoke_wheel(wheels[0])


if __name__ == "__main__":
    main()
