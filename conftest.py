"""Pytest path bootstrap (the project is stdlib-only and not installed).

``python -m unittest discover`` from the repo root already puts the repo root
on ``sys.path``; this conftest additionally makes plain ``pytest`` collection
work without an install or PYTHONPATH.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
