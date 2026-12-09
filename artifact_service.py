#!/usr/bin/env python3
#!/usr/bin/env python3
"""Top-level import surface for the cross-process artifact lifecycle service.

The implementation lives in :mod:`dulwich.artifact_service`.  This shim makes
the interface available when a source checkout is on ``PYTHONPATH`` or when
the file is executed directly from ``/workspace``.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SOURCE_ROOT = Path(__file__).resolve().parent
if (_SOURCE_ROOT / "dulwich" / "__init__.py").is_file() and str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from dulwich.artifact_service import *  # noqa: F401,F403
from dulwich.artifact_service import __all__ as __all__  # noqa: F401


if __name__ == "__main__":
    from dulwich.artifact_service import main

    raise SystemExit(main())
