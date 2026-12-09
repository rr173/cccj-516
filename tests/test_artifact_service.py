# test_artifact_service.py -- Tests for cross-process artifact lifecycle
# Copyright (C) 2026 Artifact Service Contributors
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

"""Tests for the cross-process Reftable artifact lifecycle service."""

from __future__ import annotations

import hashlib
import json
import multiprocessing as mp
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import artifact_service as service
from dulwich.object_format import SHA1
from dulwich.objects import Blob, Commit, Tree
from dulwich.pack import UnpackedObject, write_pack_data, write_pack_index_v2


def make_tree(store, files: dict[str, object]) -> Tree:
    """Build a tree from ``{path: bytes_or_nested_dict}`` and store it."""

    tree = Tree()
    for name, value in sorted(files.items()):
        if isinstance(value, dict):
            child = make_tree(store, value)
            store.add_object(child)
            tree.add(name.encode(), 0o040000, child.id)
        else:
            blob = Blob()
            blob.data = bytes(value)
            store.add_object(blob)
            tree.add(name.encode(), 0o100644, blob.id)
    store.add_object(tree)
    return tree


def make_commit(store, tree: Tree, parents: list[bytes], message: str | bytes, *, when: int = 1700000000) -> Commit:
    commit = Commit()
    commit.tree = tree.id
    commit.parents = list(parents)
    commit.author = b"Build Bot <build@example.invalid>"
    commit.committer = b"Build Bot <build@example.invalid>"
    commit.author_time = when
    commit.author_timezone = 0
    commit.commit_time = when
    commit.commit_timezone = 0
    commit.message = message.encode() if isinstance(message, str) else message
    store.add_object(commit)
    return commit


def write_pack_file(path: Path, objects: list) -> None:
    records = [
        UnpackedObject(
            int(obj.type_num),
            decomp_chunks=obj.as_raw_chunks(),
            sha=bytes.fromhex(obj.id.decode("ascii")),
            hash_func=hashlib.sha1,
        )
        for obj in objects
    ]
    with path.open("wb") as handle:
        entries, checksum = write_pack_data(
            handle.write, records, SHA1, num_records=len(records)
        )
    index_entries = sorted(
        ((oid, offset, crc) for oid, (offset, crc) in entries.items()),
        key=lambda item: item[0],
    )
    with Path(str(path) + ".idx").open("wb") as handle:
        write_pack_index_v2(handle, index_entries, checksum)


def object_exists(repo_path: Path, oid: str) -> bool:
    with service.ArtifactRepository(repo_path) as repo:
        return oid.encode() in repo.object_store


def cross_process_view_worker(
    repo_path: str,
    ready_path: str,
    hold_path: str,
    result_path: str,
    error_path: str,
) -> None:
    """Hold a view in a separate process and repeatedly read a pinned file."""

    worker_service = service.ArtifactRepository(repo_path)
    errors: list[str] = []
    expected = b"LEGACY ONLY SECRET\n"
    try:
        view = worker_service.open_view()
        Path(ready_path).write_text(view.view_id)
        while Path(hold_path).exists():
            try:
                data = view.read_file("legacy.txt")
                Path(result_path).write_bytes(data)
                if data != expected:
                    errors.append(f"unexpected data: {data!r}")
            except Exception as exc:  # noqa: BLE001 - reported to parent
                errors.append(repr(exc))
            time.sleep(0.01)
        view.close()
    finally:
        worker_service.close()
    Path(error_path).write_text("\n".join(errors))


class ArtifactLifecycleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="artifact-service-test-"))
        self.repo_path = self.tmp / "artifacts.git"
        self.repo = service.create_repository(self.repo_path, branch="main")
        self.store = self.repo.object_store

        self.shared_data = b"SHARED COMMON FILE\nline two\n"
        self.old_common = make_tree(self.store, {"shared.txt": self.shared_data})
        self.old_root = make_tree(
            self.store,
            {
                "shared.txt": self.shared_data,
                "legacy.txt": b"LEGACY ONLY SECRET\n",
                "docs": {"old.md": b"old documentation\n"},
            },
        )
        self.old_commit = make_commit(
            self.store, self.old_root, [], b"old unrelated artifact history\n", when=1700000000
        )
        self.old_common_blob = next(
            oid for name, mode, oid in self.old_root.iteritems() if name == b"shared.txt"
        )
        self.old_legacy_blob = next(
            oid for name, mode, oid in self.old_root.iteritems() if name == b"legacy.txt"
        )
        self.old_docs_tree = next(
            oid for name, mode, oid in self.old_root.iteritems() if name == b"docs"
        )
        self.old_docs_blob = self.store[self.old_docs_tree].__getitem__(b"old.md")[1]

        # Pack the complete old closure and remove its loose copies so the
        # garbage objects are physically inside a pack shared by retained ones.
        old_objects = [self.old_commit, self.old_root, self.old_common, self.store[self.old_legacy_blob], self.store[self.old_docs_tree], self.store[self.old_docs_blob], self.store[self.old_common_blob]]
        self.old_pack = self.store.add_objects([(obj, None) for obj in old_objects])
        for oid in {obj.id for obj in old_objects}:
            self.store.delete_loose_object(oid)

        self.repo.switch_branch("main", self.old_commit.id.decode())
        self.old_view = self.repo.open_view()
        self.assertEqual(self.old_view.branches, {"main": self.old_commit.id.decode()})
        self.assertEqual(
            self.old_view.read_text("legacy.txt"), "LEGACY ONLY SECRET\n"
        )
        self.assertEqual(self.old_view.read_text("docs/old.md"), "old documentation\n")

        # A brand-new, unrelated history.  It reuses the identical shared blob
        # but has no parent relationship to the old commit.
        self.new_tree = make_tree(
            self.store,
            {
                "shared.txt": self.shared_data,
                "release.txt": b"NEW RELEASE ARTIFACT\n",
                "bin": {"app.bin": b"\x00\x01\x02binary"},
            },
        )
        self.new_commit = make_commit(
            self.store, self.new_tree, [], b"new unrelated release\n", when=1700001000
        )
        self.new_release_blob = next(
            oid for name, mode, oid in self.new_tree.iteritems() if name == b"release.txt"
        )
        self.bin_tree = self.store[self.new_tree[b"bin"][1]]
        self.new_bin_blob = self.store[self.bin_tree[b"app.bin"][1]]
        # Export the genuinely new objects as a pack.  The reused shared blob
        # remains in the old pack and is resolved from the target store.
        new_objects = [
            self.new_commit,
            self.new_tree,
            self.store[self.new_release_blob],
            self.bin_tree,
            self.new_bin_blob,
        ]
        for obj in new_objects:
            self.store.delete_loose_object(obj.id)
        self.new_pack = self.tmp / "new-objects.pack"
        write_pack_file(self.new_pack, new_objects)

    def tearDown(self) -> None:
        with suppress_exception():
            self.old_view.close()
        self.repo.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_publish_cas_views_and_gc_pin_lifecycle(self) -> None:
        old_oid = self.old_commit.id.decode()
        new_oid = self.new_commit.id.decode()

        # Wrong expected old value is rejected before the branch moves.
        with self.assertRaises(service.RefCASConflict):
            self.repo.publish("main", "a" * 40, new_oid, objects=self.new_pack)
        self.assertEqual(self.repo.list_branches()["main"], old_oid)

        receipt = self.repo.publish(
            "main", old_oid, new_oid, objects=self.new_pack
        )
        self.assertEqual(receipt.commit, new_oid)
        self.assertEqual(receipt.previous_commit, old_oid)
        self.assertGreaterEqual(receipt.object_count_verified, 4)
        self.assertTrue((self.repo.receipts_dir / f"{receipt.receipt_id}.json").exists())

        # A newly opened view sees the confirmed release.
        new_view = self.repo.open_view()
        self.assertEqual(new_view.branches["main"], new_oid)
        self.assertEqual(new_view.read_text("release.txt"), "NEW RELEASE ARTIFACT\n")
        self.assertEqual(new_view.read_file("bin/app.bin"), b"\x00\x01\x02binary")
        self.assertEqual(new_view.read_text("shared.txt"), self.shared_data.decode())

        # The old view remains on the original branch snapshot and objects.
        self.assertEqual(self.old_view.branches["main"], old_oid)
        self.assertEqual(self.old_view.read_text("legacy.txt"), "LEGACY ONLY SECRET\n")
        self.assertEqual(self.old_view.read_text("shared.txt"), self.shared_data.decode())

        # Reopening the repository in a fresh process/handle sees the receipt's
        # committed ref and all objects.
        reopened = service.ArtifactRepository(self.repo_path)
        self.assertEqual(reopened.list_branches()["main"], new_oid)
        reopened.verify_closure(new_oid)
        reopened.close()

        # GC while both views are open must preserve every pinned object.
        report = self.repo.gc()
        self.assertEqual(report.attempts, 1)
        self.assertGreater(report.protected_object_count, 0)
        self.assertIsNotNone(report.retained_pack)
        # The reused shared blob was recreated as a loose object while building
        # the unrelated new fixture; GC copies it into the canonical pack and
        # removes the loose copy.
        self.assertEqual(report.deleted_loose_objects, 1)

        # Old and new views still read after GC rewrote shared packs.
        self.old_view.read_text("legacy.txt")
        self.old_view.read_text("docs/old.md")
        new_view.read_text("release.txt")
        new_view.read_file("bin/app.bin")

        # The old-only objects are still present because old_view pins them.
        self.assertTrue(object_exists(self.repo_path, self.old_legacy_blob.decode()))
        self.assertTrue(object_exists(self.repo_path, self.old_commit.id.decode()))

        # Closing the new view does not release the old view's pin.
        new_view.close()
        self.old_view.read_text("legacy.txt")

        # After the last old view closes, a quiet GC reclaims old-only history.
        self.old_view.close()
        report2 = self.repo.gc()
        self.assertGreater(report2.bytes_reclaimed, 0)

        # Old-only commit/tree/blob are gone from the object store.
        for oid in (
            self.old_commit.id.decode(),
            self.old_root.id.decode(),
            self.old_legacy_blob.decode(),
            self.old_docs_tree.decode(),
            self.old_docs_blob.decode(),
        ):
            self.assertFalse(object_exists(self.repo_path, oid), f"{oid} should be collected")

        # The identical shared blob and the confirmed new release remain.
        self.assertTrue(object_exists(self.repo_path, self.old_common_blob.decode()))
        self.assertTrue(object_exists(self.repo_path, new_oid))
        final_view = service.open_read_view(self.repo_path)
        try:
            self.assertEqual(final_view.branches["main"], new_oid)
            self.assertEqual(final_view.read_text("shared.txt"), self.shared_data.decode())
            self.assertEqual(final_view.read_text("release.txt"), "NEW RELEASE ARTIFACT\n")
        finally:
            final_view.close()

        # Only the canonical GC pack plus any newly imported? No writes since.
        pack_files = list((self.repo_path / "objects" / "pack").glob("*.pack"))
        self.assertEqual(len(pack_files), 1)
        self.assertTrue(pack_files[0].name.startswith("pack-"))

    def test_shared_parent_history_remains_readable_after_old_view_closed(self) -> None:
        old_oid = self.old_commit.id.decode()
        child_tree = make_tree(
            self.store,
            {
                "shared.txt": self.shared_data,
                "legacy.txt": b"LEGACY ONLY SECRET\n",
                "docs": {"old.md": b"old documentation\n"},
                "child.txt": b"CHILD RELEASE\n",
            },
        )
        child_commit = make_commit(
            self.store,
            child_tree,
            [self.old_commit.id],
            b"child release with shared parent history\n",
            when=1700004000,
        )

        receipt = self.repo.publish(
            "main", old_oid, child_commit.id.decode(), objects=None
        )
        self.assertEqual(receipt.commit, child_commit.id.decode())
        child_view = self.repo.open_view()

        # GC while the original old view and the new child view are both open.
        self.repo.gc()
        child_view.read_text("child.txt")
        self.old_view.read_text("legacy.txt")
        child_view.close()
        self.old_view.close()

        # The current child branch still reaches the shared parent history;
        # the next quiet GC must preserve it even though the old view is gone.
        report = self.repo.gc()
        self.assertTrue(report.stable)
        self.assertTrue(object_exists(self.repo_path, old_oid))
        self.assertTrue(object_exists(self.repo_path, child_commit.id.decode()))

        with service.open_read_view(self.repo_path) as view:
            self.assertEqual(view.branches["main"], child_commit.id.decode())
            commit_ids = {commit.id.decode() for commit in view.iter_commits("main")}
            self.assertIn(old_oid, commit_ids)
            self.assertEqual(view.read_text("child.txt"), "CHILD RELEASE\n")
            self.assertEqual(view.read_text("legacy.txt"), "LEGACY ONLY SECRET\n")
            self.assertEqual(view.read_text("docs/old.md"), "old documentation\n")
            self.assertEqual(view.read_text("shared.txt"), self.shared_data.decode())

    def test_switch_to_dangling_commit_then_gc_preserves_it(self) -> None:
        dangling_files = make_tree(
            self.store, {"dangling.txt": b"originally unreferenced\n"}
        )
        dangling = make_commit(self.store, dangling_files, [], b"dangling rescue\n", when=1700002000)
        dangling_blob = next(
            oid for _n, _m, oid in dangling_files.iteritems() if _n == b"dangling.txt"
        )
        # Pack it together with current history in one pack, then drop loose.
        objs = [dangling, dangling_files, self.store[dangling_blob]]
        self.store.add_objects([(obj, None) for obj in objs])
        for obj in objs:
            self.store.delete_loose_object(obj.id)

        receipt = self.repo.switch_branch("main", dangling.id.decode())
        self.assertEqual(receipt.commit, dangling.id.decode())
        view = self.repo.open_view()
        self.assertEqual(view.read_text("dangling.txt"), "originally unreferenced\n")
        report = self.repo.gc()
        self.assertEqual(report.attempts, 1)
        view.read_text("dangling.txt")
        view.close()
        # The original setUp view still pins the old history; close it too so
        # the next quiet collection can rewrite to the dangling branch only.
        self.old_view.close()
        report2 = self.repo.gc()
        self.assertGreater(report2.bytes_reclaimed, 0)
        self.assertTrue(object_exists(self.repo_path, dangling.id.decode()))
        self.assertTrue(object_exists(self.repo_path, dangling_blob.decode()))
        self.assertEqual(self.repo.list_branches()["main"], dangling.id.decode())
        self.assertFalse(object_exists(self.repo_path, self.old_legacy_blob.decode()))

    def test_cli_subprocess_publish_and_gc_confirmation(self) -> None:
        old_oid = self.old_commit.id.decode()
        new_oid = self.new_commit.id.decode()
        env = dict(os.environ)
        env["PYTHONPATH"] = "/workspace"

        publish_cmd = [
            sys.executable,
            "/workspace/artifact_service.py",
            "publish",
            "--repo",
            str(self.repo_path),
            "--branch",
            "main",
            "--expected-old",
            old_oid,
            "--new-commit",
            new_oid,
            "--objects",
            str(self.new_pack),
        ]
        published = subprocess.run(
            publish_cmd, capture_output=True, text=True, env=env, timeout=60, check=False
        )
        self.assertEqual(published.returncode, 0, published.stderr + published.stdout)
        receipt = json.loads(published.stdout)
        self.assertEqual(receipt["commit"], new_oid)
        self.assertEqual(receipt["previous_commit"], old_oid)

        branches_cmd = [
            sys.executable,
            "/workspace/artifact_service.py",
            "branches",
            "--repo",
            str(self.repo_path),
        ]
        branches = subprocess.run(
            branches_cmd, capture_output=True, text=True, env=env, timeout=60, check=False
        )
        self.assertEqual(branches.returncode, 0, branches.stderr)
        self.assertEqual(json.loads(branches.stdout)["branches"]["main"], new_oid)

        gc_cmd = [
            sys.executable,
            "/workspace/artifact_service.py",
            "gc",
            "--repo",
            str(self.repo_path),
        ]
        gc = subprocess.run(
            gc_cmd, capture_output=True, text=True, env=env, timeout=120, check=False
        )
        self.assertEqual(gc.returncode, 0, gc.stderr + gc.stdout)
        report = json.loads(gc.stdout)
        self.assertTrue(report["stable"])

        # The parent test's old view was opened before the CLI release and GC;
        # it must still be able to read its original file.
        self.assertEqual(self.old_view.read_text("legacy.txt"), "LEGACY ONLY SECRET\n")
        with service.ArtifactRepository(self.repo_path) as reopened:
            self.assertEqual(reopened.list_branches()["main"], new_oid)
            reopened.verify_closure(new_oid)

    def test_cross_process_view_lease_protects_during_gc(self) -> None:
        ready = self.tmp / "cross-view.ready"
        hold = self.tmp / "cross-view.hold"
        result = self.tmp / "cross-view.result"
        errors = self.tmp / "cross-view.errors"
        hold.write_text("hold")

        ctx = mp.get_context("fork")
        worker = ctx.Process(
            target=cross_process_view_worker,
            args=(str(self.repo_path), str(ready), str(hold), str(result), str(errors)),
        )
        worker.start()
        try:
            deadline = time.time() + 20
            while not ready.exists() and worker.is_alive() and time.time() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists(), "cross-process view did not open")
            time.sleep(0.1)

            report = self.repo.gc()
            self.assertGreater(report.protected_object_count, 0)

            deadline = time.time() + 20
            while not result.exists() and worker.is_alive() and time.time() < deadline:
                time.sleep(0.02)
            self.assertEqual(result.read_bytes(), b"LEGACY ONLY SECRET\n")

            hold.unlink()
            worker.join(20)
            self.assertEqual(worker.exitcode, 0)
            self.assertEqual(errors.read_text(), "")
        finally:
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
            with suppress_exception():
                hold.unlink()

    def test_concurrent_publish_and_branch_switch_during_gc_retry(self) -> None:
        old_oid = self.old_commit.id.decode()
        new_oid = self.new_commit.id.decode()
        self.repo.switch_branch("hotfix", old_oid)

        dangling_tree = make_tree(
            self.store, {"dangling.txt": b"dangling concurrent history\n" * 50}
        )
        dangling_commit = make_commit(
            self.store, dangling_tree, [], b"dangling concurrent commit\n", when=1700003000
        )
        dangling_blob = next(
            oid for _name, _mode, oid in dangling_tree.iteritems() if _name == b"dangling.txt"
        )
        dangling_objects = [
            dangling_commit,
            dangling_tree,
            self.store[dangling_blob],
        ]
        self.store.add_objects([(obj, None) for obj in dangling_objects])
        for obj in dangling_objects:
            self.store.delete_loose_object(obj.id)

        original_build = service.ArtifactRepository._build_replacement_pack
        first_built = threading.Event()
        release_first = threading.Event()
        build_calls = 0

        def delayed_build(self, protected, run_id, *, attempt):
            nonlocal build_calls
            candidate = original_build(self, protected, run_id, attempt=attempt)
            build_calls += 1
            if attempt == 1:
                first_built.set()
                if not release_first.wait(20):
                    raise RuntimeError("timed out waiting for concurrent publishers")
            return candidate

        self.addCleanup(
            setattr, service.ArtifactRepository, "_build_replacement_pack", original_build
        )
        service.ArtifactRepository._build_replacement_pack = delayed_build

        gc_service = service.ArtifactRepository(self.repo_path)
        gc_result: dict[str, object] = {}

        def run_gc() -> None:
            try:
                gc_result["report"] = gc_service.gc()
            except BaseException as exc:  # captured for assertion in main thread
                gc_result["error"] = exc
            finally:
                gc_service.close()

        gc_thread = threading.Thread(target=run_gc, name="gc-worker")
        gc_thread.start()
        self.assertTrue(first_built.wait(20), "GC did not build its first candidate")

        # While GC is between candidate construction and its stable transition,
        # a cooperating publisher releases a new unrelated history on main and
        # another legal operation points hotfix at an existing dangling commit.
        publisher = service.ArtifactRepository(self.repo_path)
        try:
            publish_receipt = publisher.publish(
                "main", old_oid, new_oid, objects=self.new_pack
            )
            move_receipt = publisher.switch_branch(
                "hotfix", dangling_commit.id.decode(), expected_old=old_oid
            )
        finally:
            publisher.close()
        self.assertEqual(publish_receipt.commit, new_oid)
        self.assertEqual(move_receipt.commit, dangling_commit.id.decode())

        release_first.set()
        gc_thread.join(30)
        self.assertFalse(gc_thread.is_alive(), "GC thread did not finish")
        self.assertNotIn("error", gc_result, gc_result.get("error"))
        report = gc_result["report"]
        assert isinstance(report, service.GCReport)
        self.assertGreaterEqual(report.attempts, 2)
        self.assertEqual(build_calls, report.attempts)

        with service.ArtifactRepository(self.repo_path) as check:
            branches = check.list_branches()
            self.assertEqual(branches["main"], new_oid)
            self.assertEqual(branches["hotfix"], dangling_commit.id.decode())
            check.verify_closure(new_oid)
            check.verify_closure(dangling_commit.id.decode())

        main_view = service.open_read_view(self.repo_path)
        try:
            self.assertEqual(main_view.branches["main"], new_oid)
            self.assertEqual(main_view.read_text("release.txt"), "NEW RELEASE ARTIFACT\n")
        finally:
            main_view.close()

        with service.ArtifactRepository(self.repo_path) as check:
            hotfix_view2 = check.open_view()
            try:
                self.assertEqual(hotfix_view2.branches["hotfix"], dangling_commit.id.decode())
                self.assertEqual(
                    hotfix_view2.read_text("dangling.txt", ref="hotfix"),
                    "dangling concurrent history\n" * 50,
                )
            finally:
                hotfix_view2.close()

    def test_corrupt_or_missing_new_closure_does_not_publish(self) -> None:
        bad_tree = make_tree(self.store, {"missing.txt": b"x"})
        bad_commit = make_commit(self.store, bad_tree, [], b"bad\n")
        # Do not supply any objects: they are already loose in target though.
        # Remove the blob to simulate an incomplete supplied history.
        blob_oid = next(oid for _n, _m, oid in bad_tree.iteritems() if _n == b"missing.txt")
        self.store.delete_loose_object(blob_oid)
        with self.assertRaises(service.ObjectClosureError):
            self.repo.publish("main", self.old_commit.id.decode(), bad_commit.id.decode())
        self.assertEqual(self.repo.list_branches()["main"], self.old_commit.id.decode())


class suppress_exception:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True


if __name__ == "__main__":
    unittest.main(verbosity=2)
