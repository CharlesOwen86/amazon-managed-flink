"""Zip Python sources for an MSF Python Flink application. No AWS call."""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "dist" / "pyflink-job.zip"
INCLUDE = ("streaming", "producers")


def package(out: Path | None = None) -> Path:
    dest = out or DEFAULT_OUT
    dest.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for folder in INCLUDE:
            root = ROOT / folder
            for path in root.rglob("*"):
                if path.suffix == ".py":
                    zf.write(path, path.relative_to(ROOT).as_posix())
    return dest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args(argv)
    path = package(Path(args.out))
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
