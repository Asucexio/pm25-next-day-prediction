"""Central logging configuration for pipeline scripts and tests."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from src.config import LOG_DIR

_LOG_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def configure_logging(level: int = logging.INFO, log_file: Path | None = None) -> None:
    """Configure root logging once (console + optional UTF-8 file handler).

    Calling this repeatedly is safe; handlers are only added once for a given
    target file path.
    """
    root = logging.getLogger()
    root.setLevel(level)

    if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler) for h in root.handlers):
        console = logging.StreamHandler(sys.stdout)
        console.setFormatter(logging.Formatter(_LOG_FORMAT))
        root.addHandler(console)

    target = log_file or (LOG_DIR / "pipeline.log")
    target.parent.mkdir(parents=True, exist_ok=True)
    resolved = target.resolve()
    has_file_handler = any(
        isinstance(h, logging.FileHandler) and Path(h.baseFilename).resolve() == resolved
        for h in root.handlers
    )
    if not has_file_handler:
        file_handler = logging.FileHandler(target, encoding="utf-8")
        file_handler.setFormatter(logging.Formatter(_LOG_FORMAT))
        root.addHandler(file_handler)
