# reftable_group.py -- Whole-prefix operations for Dulwich reftable repositories
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later

"""Public group-rename and online-merge API for reftable repositories.

The implementation and storage integration live in :mod:`dulwich.reftable`;
this module is a small, stable entry point for callers that prefer a
group-operation-specific import path.
"""

from .reftable import (
    EmptyRefGroupError,
    GroupRenameResult,
    InvalidRefPrefixError,
    RefNameConflictError,
    ReftableMergeError,
    ReftableMergeResult,
    ReftableReadTransaction,
    ReftableRefError,
    ReftableRefsContainer,
    compact_reftable,
    compact_reftable_tables,
    compact_reftables,
    merge_reftable,
    merge_reftables,
    merge_reftable_tables,
    move_ref_prefix,
    read_reftable_transaction,
    rename_prefix,
    rename_ref_group,
    rename_ref_prefix,
    rename_ref_prefixes,
    rename_refs_by_prefix,
    rename_prefixed_refs,
    rename_reftable_group,
)

__all__ = [
    "EmptyRefGroupError",
    "GroupRenameResult",
    "InvalidRefPrefixError",
    "RefNameConflictError",
    "ReftableMergeError",
    "ReftableMergeResult",
    "ReftableReadTransaction",
    "ReftableRefError",
    "ReftableRefsContainer",
    "compact_reftable",
    "compact_reftable_tables",
    "compact_reftables",
    "merge_reftable",
    "merge_reftables",
    "merge_reftable_tables",
    "move_ref_prefix",
    "read_reftable_transaction",
    "rename_prefix",
    "rename_ref_group",
    "rename_ref_prefix",
    "rename_ref_prefixes",
    "rename_refs_by_prefix",
    "rename_prefixed_refs",
    "rename_reftable_group",
]
