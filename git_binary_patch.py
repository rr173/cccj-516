#!/usr/bin/env python3
# git_binary_patch.py -- Alternative top-level import name for the same interface.
#
# Copyright (C) 2026 Binary Patch Interface Contributors
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later
# Dulwich is dual-licensed under the Apache License, Version 2.0 and the GNU
# General Public License as published by the Free Software Foundation; version 2.0
# or (at your option) any later version.

"""Alias module for :mod:`dulwich.binary_patch` (``import git_binary_patch``)."""

from __future__ import annotations

import sys
from pathlib import Path

_SOURCE_ROOT = Path(__file__).resolve().parent
if (_SOURCE_ROOT / "dulwich" / "__init__.py").is_file() and str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from dulwich.binary_patch import (  # noqa: E402
    BaseTreeMismatch,
    BinaryPatchError,
    PatchApplyResult,
    PatchChange,
    PatchCorruptError,
    PatchUnsupportedError,
    apply_binary_patch,
    apply_binary_patch_detailed,
    apply_binary_patch_to_tree,
    apply_git_binary_patch,
    apply_patch_to_tree,
    apply_tree_patch,
    main,
)

__all__ = [
    "BaseTreeMismatch",
    "BinaryPatchError",
    "PatchApplyResult",
    "PatchChange",
    "PatchCorruptError",
    "PatchUnsupportedError",
    "apply_binary_patch",
    "apply_binary_patch_detailed",
    "apply_binary_patch_to_tree",
    "apply_git_binary_patch",
    "apply_patch_to_tree",
    "apply_tree_patch",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
