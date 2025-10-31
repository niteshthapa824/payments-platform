#!/usr/bin/env python3
"""
Copy the streaming report outputs from the Spark volume into the host-mounted
reports directory so they are easily accessible outside the containers.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Iterable


def _iter_source_files(source_root: Path) -> Iterable[Path]:
    """Yield files beneath the streaming source directory."""
    for path in source_root.rglob("*"):
        if path.is_file():
            yield path


def copy_streaming_reports(
    source_dir: str | Path = "/opt/spark/reports",
    destination_dir: str | Path = "/opt/airflow/reports/streaming",
) -> None:
    """Copy streaming report artifacts onto the host-mounted filesystem."""
    source_root = Path(source_dir)
    destination_root = Path(destination_dir)

    if not source_root.exists():
        raise RuntimeError(f"Streaming source directory not found: {source_root}")

    destination_root.mkdir(parents=True, exist_ok=True)

    for file_path in _iter_source_files(source_root):
        relative = file_path.relative_to(source_root)
        target_path = destination_root / relative
        target_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(file_path, target_path)


def main() -> None:
    copy_streaming_reports()


if __name__ == "__main__":
    main()
