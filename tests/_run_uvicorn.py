"""Isolated uvicorn launcher for regression subprocesses.

Only the two explicit paths passed through the environment are added to
``sys.path``; the process runs with ``-I`` semantics (no user site-packages,
no script directory on ``sys.path``), matching the project's rule that
untrusted data directories must never contribute importable modules.
"""

from __future__ import annotations

import os
import sys

for path in (os.environ["SERVER_LIBS"], os.environ["SERVER_PKG"]):
    if path not in sys.path:
        sys.path.insert(0, path)

import uvicorn  # noqa: E402

if __name__ == "__main__":
    uvicorn.main()
