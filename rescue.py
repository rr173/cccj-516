#!/usr/bin/env python3
# rescue.py -- Convenience top-level re-export of dulwich.rescue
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

"""Convenience import surface for the damaged-pack rescue interface.

The implementation lives in :mod:`dulwich.rescue`; this module allows a
source-checkout caller to use ``import rescue`` from ``/workspace``.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SOURCE_ROOT = Path(__file__).resolve().parent
if (_SOURCE_ROOT / "dulwich" / "__init__.py").is_file() and str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from dulwich.rescue import (
    BranchRequest,
    BranchRescueResult,
    PackSalvager,
    RescueResult,
    collect_branch_closure,
    main,
    rescue_bundle,
    rescue_branches,
    rescue_pack_bundle,
    write_rescue_bundle,
)

__all__ = [
    "BranchRequest",
    "BranchRescueResult",
    "PackSalvager",
    "RescueResult",
    "collect_branch_closure",
    "main",
    "rescue_bundle",
    "rescue_branches",
    "rescue_pack_bundle",
    "write_rescue_bundle",
]


if __name__ == "__main__":
    raise SystemExit(main())
