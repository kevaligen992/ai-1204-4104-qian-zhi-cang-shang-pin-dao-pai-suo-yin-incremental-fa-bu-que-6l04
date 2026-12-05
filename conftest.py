"""Pytest bootstrap for the ``src/`` layout.

The project documents ``PYTHONPATH=src python3 -m unittest discover`` and, after
``scripts/solo-dev.sh``, ``.venv/bin/python -m pytest -q``.  The venv prep does
not always produce a working editable install (the package declares an empty
``build-system.requires``), so this root conftest makes ``fresh_index_ledger``
importable for plain pytest invocations in every environment.  It only adds a
path entry; test collection and behavior are unaffected.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
