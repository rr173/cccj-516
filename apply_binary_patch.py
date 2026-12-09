#!/usr/bin/env python3
"""Command-line wrapper for :mod:`dulwich.binary_patch`.

Usage:
    apply_binary_patch.py --repo /path/to/bare.git --base-tree <tree-sha> patch.bin
    cat patch.bin | apply_binary_patch.py --repo ... --base-tree ... -

Prints the new root tree id on success. Exit codes:
    0 success; 2 patch corrupt; 3 base tree mismatch;
    4 unsupported patch; 5 other interface error; 1 unexpected error.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SOURCE_ROOT = Path(__file__).resolve().parent
if (_SOURCE_ROOT / "dulwich" / "__init__.py").is_file() and str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from dulwich.binary_patch import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
