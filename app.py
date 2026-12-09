"""Server entry point for Khanza HMS Mobile JKN Service (FastAPI + headless runner)."""

from __future__ import annotations

import os
from pathlib import Path
import sys

import uvicorn

_SRC_DIR = Path(__file__).resolve().parent / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))


def main() -> int:
    """Launch the FastAPI Web Dashboard and background sync runner via Uvicorn."""
    host = os.environ.get("MJKN_HOST", "0.0.0.0")
    port = int(os.environ.get("MJKN_PORT", "5105"))
    uvicorn.run(
        "mobilejkn.web.app:app",
        host=host,
        port=port,
        workers=1,
        timeout_graceful_shutdown=5,
        log_level=os.environ.get("MJKN_LOG_LEVEL", "info").lower(),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
