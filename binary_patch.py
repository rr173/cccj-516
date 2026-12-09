#!/usr/bin/env python3
# binary_patch.py -- Convenience top-level re-export of dulwich.binary_patch
#
# Copyright (C) 2026 Binary Patch Interface Contributors
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later
# Dulwich is dual-licensed under the Apache License, Version 2.0 and the GNU
# General Public License as published by the Free Software Foundation; version 2.0
# or (at your option) any later version. You can redistribute it and/or
# modify it under the terms of either of these two licenses.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""Convenience import surface for the streaming Git binary patch interface.

The implementation lives in :mod:`dulwich.binary_patch`; this module allows a
source-checkout caller to use ``import binary_patch`` from ``/workspace``.

The primary entry point is :func:`apply_binary_patch`, which takes a bare
repository, a read-once binary patch stream and a base tree id and returns the
new root tree id.
"""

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
