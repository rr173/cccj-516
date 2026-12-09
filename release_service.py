"""Compatibility alias for the release/publish portion of artifact service."""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent
if (_ROOT / "dulwich" / "__init__.py").is_file() and str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from dulwich.artifact_service import *  # noqa: F401,F403
from dulwich.artifact_service import __all__ as __all__  # noqa: F401

ReleaseService = ArtifactRepository  # noqa: F405
publish = publish_release  # noqa: F405
