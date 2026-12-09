from __future__ import annotations

import zipfile
from pathlib import Path

from scripts.package_pyflink import package


def test_package_zip_contains_job(tmp_path: Path) -> None:
    dest = tmp_path / "job.zip"
    package(dest)
    with zipfile.ZipFile(dest) as zf:
        names = set(zf.namelist())
    assert "streaming/pyflink_job.py" in names
    assert "streaming/windows.py" in names
    assert "producers/clickstream.py" in names
