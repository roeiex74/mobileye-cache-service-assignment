"""Root conftest: inserts ``src/`` on ``sys.path`` so tests can ``import cache_service``."""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
