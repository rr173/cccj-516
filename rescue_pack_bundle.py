#!/usr/bin/env python3
# rescue_pack_bundle.py -- Command-line entry point for dulwich.rescue
# Copyright (C) 2026 Rescue Interface Contributors
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later
# Dulwich is dual-licensed under the Apache License, Version 2.0 and the GNU
# General Public License as published by the Free Software Foundation; version 2.0
# or (at your option) any later version. You can redistribute it and/or
# modify it under the terms of either of these two licenses.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Command-line entry point for :mod:`dulwich.rescue`.

Example:
    python3 rescue_pack_bundle.py \
        --pack /backup/pack.pack \
        --index /backup/pack.idx \
        --output /tmp/rescued.bundle \
        --branch main=<commit-sha> \
        --branch feature=<commit-sha>
"""

from __future__ import annotations

import sys
from pathlib import Path

# When this file is run directly from a source checkout, make the sibling
# ``dulwich`` package importable.  An installed Dulwich takes precedence via
# normal sys.path ordering after this insertion? Insert at end? We insert at 0
# only if the sibling package exists and no dulwich is importable? Simpler insert
# parent at 0; in deployment /workspace is expected source.
_SOURCE_ROOT = Path(__file__).resolve().parent
if (_SOURCE_ROOT / "dulwich" / "__init__.py").is_file():
    sys.path.insert(0, str(_SOURCE_ROOT))

from dulwich.rescue import (  # noqa: E402
    BranchRequest,
    RescueResult,
    main,
    rescue_bundle,
    rescue_pack_bundle,
    rescue_branches,
)

__all__ = [
    "BranchRequest",
    "RescueResult",
    "main",
    "rescue_bundle",
    "rescue_branches",
    "rescue_pack_bundle",
]

if __name__ == "__main__":
    raise SystemExit(main())
