# test_rescue.py -- Tests for damaged-pack branch rescue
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
# You should have received a copy of the licenses; if not, see
# <http://www.gnu.org/licenses/> for a copy of the GNU General Public License
# and <http://www.apache.org/licenses/LICENSE-2.0> for a copy of the Apache
# License, Version 2.0.
#

"""Regression tests for the damaged-pack branch rescue interface."""

from __future__ import annotations

import hashlib
import shutil
import tempfile
import unittest
from pathlib import Path

from dulwich.bundle import read_bundle
from dulwich.object_format import SHA1
from dulwich.object_store import MemoryObjectStore
from dulwich.pack import UnpackedObject, write_pack_data, write_pack_index_v2
from dulwich.rescue import rescue_pack_bundle


def object_id(type_num: int, payload: bytes) -> bytes:
    name = {1: b"commit", 2: b"tree", 3: b"blob", 4: b"tag"}[type_num]
    header = name + b" " + str(len(payload)).encode("ascii") + b"\x00"
    return hashlib.sha1(header + payload).digest()


def make_blob(data: bytes) -> tuple[bytes, int, bytes]:
    return object_id(3, data), 3, data


def make_tree(entries: list[tuple[int, bytes, bytes]]) -> tuple[bytes, int, bytes]:
    payload = b"".join(
        f"{mode:o} ".encode("ascii") + name + b"\x00" + oid
        for mode, name, oid in entries
    )
    return object_id(2, payload), 2, payload


def make_commit(tree: bytes, parents: list[bytes], message: bytes) -> tuple[bytes, int, bytes]:
    payload = b"tree " + tree.hex().encode("ascii") + b"\n"
    payload += b"".join(
        b"parent " + parent.hex().encode("ascii") + b"\n" for parent in parents
    )
    payload += (
        b"author Test <test@example.invalid> 1700000000 +0000\n"
        b"committer Test <test@example.invalid> 1700000000 +0000\n\n"
    )
    payload += message
    return object_id(1, payload), 1, payload


class RescuePackTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rescue-test-"))
        self.pack_path = self.tmp / "backup.pack"
        self.idx_path = self.tmp / "backup.idx"

        common_blob, _, common_payload = make_blob(b"common shared file\n" * 10)
        common_tree, _, common_tree_payload = make_tree(
            [(0o100644, b"common.txt", common_blob)]
        )
        base_commit, _, base_commit_payload = make_commit(
            common_tree, [], b"base\n"
        )

        good_blob, _, good_payload = make_blob(b"GOOD BRANCH DATA\n" * 20)
        good_tree, _, good_tree_payload = make_tree(
            [
                (0o100644, b"common.txt", common_blob),
                (0o100644, b"good.txt", good_blob),
            ]
        )
        good_commit, _, good_commit_payload = make_commit(
            good_tree, [base_commit], b"good branch\n"
        )

        bad_blob, _, bad_payload = make_blob(b"BAD BRANCH DAMAGED DATA\n" * 20)
        external_gitlink = bytes.fromhex("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        bad_tree, _, bad_tree_payload = make_tree(
            [
                (0o100644, b"common.txt", common_blob),
                (0o100644, b"bad.txt", bad_blob),
                (0o160000, b"submodule", external_gitlink),
            ]
        )
        bad_commit, _, bad_commit_payload = make_commit(
            bad_tree, [base_commit], b"bad branch\n"
        )

        # Put the bad-only objects first and the good-only objects later.
        self.records = [
            (bad_commit, 1, bad_commit_payload),
            (bad_tree, 2, bad_tree_payload),
            (bad_blob, 3, bad_payload),
            (common_blob, 3, common_payload),
            (common_tree, 2, common_tree_payload),
            (base_commit, 1, base_commit_payload),
            (good_blob, 3, good_payload),
            (good_tree, 2, good_tree_payload),
            (good_commit, 1, good_commit_payload),
        ]
        self.oids = [oid for oid, _type, _data in self.records]
        self.bad_blob = bad_blob
        self.good_commit = good_commit
        self.bad_commit = bad_commit
        self.good_closure = {
            good_commit,
            good_tree,
            good_blob,
            base_commit,
            common_tree,
            common_blob,
        }
        self.bad_closure = {
            bad_commit,
            bad_tree,
            bad_blob,
            base_commit,
            common_tree,
            common_blob,
        }

        unpacked = [
            UnpackedObject(
                type_num,
                decomp_chunks=[payload],
                sha=oid,
                hash_func=hashlib.sha1,
            )
            for oid, type_num, payload in self.records
        ]
        with self.pack_path.open("wb") as f:
            self.entries, pack_checksum = write_pack_data(
                f.write, unpacked, SHA1, num_records=len(unpacked)
            )
        with self.idx_path.open("wb") as f:
            write_pack_index_v2(
                f,
                [
                    (oid, self.entries[oid][0], self.entries[oid][1])
                    for oid in self.oids
                ],
                pack_checksum,
            )

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _read_bundle_refs_and_objects(self, bundle_path: Path) -> tuple[set[bytes], set[bytes]]:
        with bundle_path.open("rb") as f:
            bundle = read_bundle(f)
            try:
                refs = set(bundle.references)
                store = MemoryObjectStore()
                bundle.store_objects(store)
                stored = {
                    value.decode("ascii")
                    if isinstance(value, bytes) and len(value) == 40
                    else value.hex()
                    for value in store
                }
            finally:
                bundle.close()
        return refs, stored

    def test_valid_bundle_contains_both_branches_and_all_objects(self) -> None:
        output = self.tmp / "valid.bundle"
        result = rescue_pack_bundle(
            self.pack_path,
            self.idx_path,
            {
                "good": self.good_commit.hex(),
                "bad": self.bad_commit.hex(),
            },
            output,
        )

        self.assertTrue(result.success, result.fatal_error)
        self.assertEqual(output.stat().st_size, result.bundle_size)
        self.assertEqual(
            {b.name: b.status for b in result.branches},
            {"good": "recovered", "bad": "recovered"},
        )
        self.assertEqual(result.object_count, len(self.oids))

        refs, stored = self._read_bundle_refs_and_objects(output)
        self.assertEqual(
            refs, {b"refs/heads/good", b"refs/heads/bad"}
        )
        for oid in self.oids:
            self.assertIn(oid.hex(), stored)
        # The external submodule commit is intentionally not in the pack.
        self.assertNotIn("a" * 40, stored)

    def test_middle_corruption_isolates_later_complete_branch_and_reuse(self) -> None:
        corrupt_pack = self.tmp / "corrupt.pack"
        shutil.copyfile(self.pack_path, corrupt_pack)
        bad_offset = self.entries[self.bad_blob][0]
        with corrupt_pack.open("r+b") as f:
            f.seek(bad_offset + 8)
            old = f.read(1)
            f.seek(bad_offset + 8)
            f.write(bytes([old[0] ^ 0xFF]))

        corrupt_bundle = self.tmp / "corrupt.bundle"
        result = rescue_pack_bundle(
            corrupt_pack,
            self.idx_path,
            [
                ("good", self.good_commit.hex()),
                ("bad", self.bad_commit.hex()),
            ],
            corrupt_bundle,
        )

        self.assertTrue(result.success, result.fatal_error)
        statuses = {b.name: b.status for b in result.branches}
        self.assertEqual(statuses, {"good": "recovered", "bad": "failed"})
        bad_result = result.failed_branches[0]
        self.assertEqual(bad_result.missing_object, self.bad_blob.hex())
        self.assertIn(
            bad_result.error_code,
            {"zlib_corrupt", "object_hash_mismatch", "object_length_mismatch"},
        )
        self.assertEqual(result.object_count, len(self.good_closure))

        refs, stored = self._read_bundle_refs_and_objects(corrupt_bundle)
        self.assertEqual(refs, {b"refs/heads/good"})
        for oid in self.good_closure:
            self.assertIn(oid.hex(), stored)
        for oid in self.bad_closure - self.good_closure:
            self.assertNotIn(oid.hex(), stored)

        # The same process must be able to process the undamaged backup next.
        reuse_bundle = self.tmp / "reuse.bundle"
        reuse = rescue_pack_bundle(
            self.pack_path,
            self.idx_path,
            [("good", self.good_commit.hex()), ("bad", self.bad_commit.hex())],
            reuse_bundle,
        )
        self.assertTrue(reuse.success, reuse.fatal_error)
        self.assertEqual(
            {b.name: b.status for b in reuse.branches},
            {"good": "recovered", "bad": "recovered"},
        )

    def test_shared_dependency_corruption_rejects_all_needing_branches(self) -> None:
        # The common blob is record 4; corrupt its compressed stream.
        common_oid = self.oids[3]
        corrupt_pack = self.tmp / "shared-corrupt.pack"
        shutil.copyfile(self.pack_path, corrupt_pack)
        offset = self.entries[common_oid][0]
        with corrupt_pack.open("r+b") as f:
            f.seek(offset + 8)
            old = f.read(1)
            f.seek(offset + 8)
            f.write(bytes([old[0] ^ 0xFF]))

        output = self.tmp / "shared.bundle"
        result = rescue_pack_bundle(
            corrupt_pack,
            self.idx_path,
            {
                "good": self.good_commit.hex(),
                "bad": self.bad_commit.hex(),
            },
            output,
        )

        self.assertFalse(result.success)
        self.assertIsNone(result.bundle_path)
        self.assertFalse(output.exists())
        self.assertEqual(len(result.failed_branches), 2)
        self.assertTrue(
            all(b.error_code in {
                "zlib_corrupt",
                "object_hash_mismatch",
                "object_length_mismatch",
                "delta_corrupt",
            } for b in result.failed_branches)
        )


if __name__ == "__main__":
    unittest.main()
