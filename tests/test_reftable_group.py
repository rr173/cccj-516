# test_reftable_group.py -- Whole-prefix rename and online reftable merge tests

import multiprocessing as mp
import os
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dulwich.reftable import (  # noqa: E402
    REF_VALUE_PEELED,
    REF_VALUE_REF,
    REF_VALUE_SYMREF,
    EmptyRefGroupError,
    InvalidRefPrefixError,
    Ref,
    RefNameConflictError,
    RefUpdate,
    ReftableMergeResult,
    ReftableRefsContainer,
    compact_reftable_tables,
    rename_ref_prefix,
    read_reftable_transaction,
)

SHA_API = b"11" * 20
SHA_UI = b"22" * 20
SHA_OTHER = b"33" * 20
SHA_CHILD = b"44" * 20
SHA_NEW = b"55" * 20
SHA_TAG = b"66" * 20
SHA_PEELED = b"77" * 20


class ReftableGroupRenameTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp_dir.name, "bare")
        os.makedirs(self.path)
        self.refs = ReftableRefsContainer(self.path)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def add_standard_group(self) -> None:
        self.refs.set_if_equals(b"refs/heads/trial/api", None, SHA_API)
        self.refs.set_if_equals(b"refs/heads/trial/ui", None, SHA_UI)
        self.refs.set_if_equals(b"refs/heads/trial/nested/leaf", None, SHA_CHILD)
        self.refs.set_symbolic_ref(b"HEAD", b"refs/heads/trial/api")
        self.refs.set_symbolic_ref(
            b"refs/heads/release-alias", b"refs/heads/trial/ui"
        )
        self.refs.set_symbolic_ref(
            b"refs/remotes/origin/HEAD", b"refs/heads/trial/nested/leaf"
        )
        self.refs.set_symbolic_ref(
            b"refs/heads/unrelated-alias", b"refs/heads/other"
        )
        self.refs.set_if_equals(b"refs/heads/other", None, SHA_OTHER)
        # A dangling target inside the source group is not a moved name and
        # must remain untouched.
        self.refs.set_symbolic_ref(
            b"refs/heads/dangling-alias", b"refs/heads/trial/missing"
        )

    def test_rename_moves_records_and_rewrites_all_direct_symref_targets(self) -> None:
        self.add_standard_group()

        result = self.refs.rename_ref_prefix(
            b"refs/heads/trial/", b"refs/heads/release/"
        )

        self.assertEqual(
            dict(result.moved),
            {
                b"refs/heads/trial/api": b"refs/heads/release/api",
                b"refs/heads/trial/nested/leaf": b"refs/heads/release/nested/leaf",
                b"refs/heads/trial/ui": b"refs/heads/release/ui",
            },
        )
        self.assertEqual(
            dict(result.updated_symrefs),
            {
                b"HEAD": (
                    b"refs/heads/trial/api",
                    b"refs/heads/release/api",
                ),
                b"refs/heads/release-alias": (
                    b"refs/heads/trial/ui",
                    b"refs/heads/release/ui",
                ),
                b"refs/remotes/origin/HEAD": (
                    b"refs/heads/trial/nested/leaf",
                    b"refs/heads/release/nested/leaf",
                ),
            },
        )
        # The dangling alias targets a name that has no live moved record, so
        # it is not rewritten or reported as an updated symbolic reference.
        self.assertNotIn(b"refs/heads/dangling-alias", result.updated_symrefs)

        for old_name in (
            b"refs/heads/trial/api",
            b"refs/heads/trial/ui",
            b"refs/heads/trial/nested/leaf",
        ):
            with self.assertRaises(KeyError):
                self.refs.read_loose_ref(old_name)

        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/release/api"), SHA_API
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/release/ui"), SHA_UI
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/release/nested/leaf"),
            SHA_CHILD,
        )
        self.assertEqual(self.refs[b"refs/heads/release/api"], SHA_API)
        self.assertEqual(self.refs[b"refs/heads/release/ui"], SHA_UI)
        self.assertEqual(
            self.refs[b"refs/heads/release/nested/leaf"], SHA_CHILD
        )

        self.assertEqual(
            self.refs.read_loose_ref(b"HEAD"),
            b"ref: refs/heads/release/api",
        )
        self.assertEqual(self.refs[b"HEAD"], SHA_API)
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/release-alias"),
            b"ref: refs/heads/release/ui",
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/remotes/origin/HEAD"),
            b"ref: refs/heads/release/nested/leaf",
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/unrelated-alias"),
            b"ref: refs/heads/other",
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/dangling-alias"),
            b"ref: refs/heads/trial/missing",
        )

        # The module-level path API and a newly opened container agree.
        reopened = read_reftable_transaction(self.path)
        self.assertEqual(
            reopened.read_loose_ref(b"HEAD"),
            b"ref: refs/heads/release/api",
        )

    def test_rename_preserves_peeled_and_symbolic_record_types(self) -> None:
        self.refs._commit_updates(
            [
                RefUpdate(
                    b"refs/heads/trial/peeled",
                    REF_VALUE_PEELED,
                    SHA_TAG + SHA_PEELED,
                ),
                RefUpdate(
                    b"refs/heads/trial/symlink",
                    REF_VALUE_SYMREF,
                    b"refs/heads/trial/peeled",
                ),
            ]
        )

        result = rename_ref_prefix(
            self.path, b"refs/heads/trial/", b"refs/heads/newgroup/"
        )

        self.assertEqual(
            result.moved[b"refs/heads/trial/peeled"],
            b"refs/heads/newgroup/peeled",
        )
        self.assertEqual(
            self.refs._read_committed_state()[Ref(b"refs/heads/newgroup/peeled")][0],
            REF_VALUE_PEELED,
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/newgroup/peeled"), SHA_TAG
        )
        self.assertEqual(
            self.refs.get_peeled(b"refs/heads/newgroup/peeled"), SHA_PEELED
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/newgroup/symlink"),
            b"ref: refs/heads/newgroup/peeled",
        )

    def test_read_transaction_is_snapshot_and_new_transaction_sees_commit(
        self,
    ) -> None:
        self.add_standard_group()
        transaction = self.refs.read_transaction()
        old_names = set(transaction.list_refs())
        self.assertIn(b"refs/heads/trial/api", old_names)

        rename_ref_prefix(
            self.path, b"refs/heads/trial/", b"refs/heads/release/"
        )
        self.refs.set_if_equals(b"refs/heads/later/write", None, SHA_NEW)

        # The old transaction remains at its opening commit.
        self.assertEqual(set(transaction.list_refs()), old_names)
        self.assertEqual(
            transaction.read_loose_ref(b"HEAD"),
            b"ref: refs/heads/trial/api",
        )
        self.assertEqual(transaction.resolve_ref(b"HEAD"), SHA_API)
        self.assertEqual(
            transaction.read_loose_ref(b"refs/heads/trial/ui"), SHA_UI
        )
        with self.assertRaises(KeyError):
            transaction.read_loose_ref(b"refs/heads/release/api")
        with self.assertRaises(KeyError):
            transaction.read_loose_ref(b"refs/heads/later/write")
        transaction.close()

        new_transaction = self.refs.transaction()
        self.assertIn(b"refs/heads/release/api", new_transaction.list_refs())
        self.assertIn(b"refs/heads/later/write", new_transaction.list_refs())
        self.assertEqual(
            new_transaction.read_loose_ref(b"HEAD"),
            b"ref: refs/heads/release/api",
        )
        self.assertEqual(new_transaction.resolve_ref(b"HEAD"), SHA_API)

    def test_invalid_prefixes_are_rejected_without_changes(self) -> None:
        self.add_standard_group()
        list_before = Path(self.refs.tables_list_path).read_bytes()
        files_before = {
            name for name in os.listdir(self.refs.reftable_dir) if name.endswith(".ref")
        }

        invalid_cases = [
            (b"refs/tags/trial/", b"refs/heads/release/"),
            (b"refs/heads/trial", b"refs/heads/release/"),
            (b"refs/heads/trial//", b"refs/heads/release/"),
            (b"refs/heads/../trial/", b"refs/heads/release/"),
            (b"refs/heads/trial[bad]/", b"refs/heads/release/"),
            (b"refs/heads/trial/", b"refs/heads/trial/"),
            (b"refs/heads/trial/", b"refs/heads/trial/nested/"),
            (b"refs/heads/trial/nested/", b"refs/heads/trial/"),
        ]
        for source, target in invalid_cases:
            with self.subTest(source=source, target=target):
                with self.assertRaises(InvalidRefPrefixError):
                    rename_ref_prefix(self.path, source, target)

        with self.assertRaises(EmptyRefGroupError):
            rename_ref_prefix(
                self.path, b"refs/heads/does-not-exist/", b"refs/heads/dest/"
            )

        list_after = Path(self.refs.tables_list_path).read_bytes()
        files_after = {
            name for name in os.listdir(self.refs.reftable_dir) if name.endswith(".ref")
        }
        self.assertEqual(list_before, list_after)
        self.assertEqual(files_before, files_after)
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/trial/api"), SHA_API
        )

    def test_exact_destination_collision_is_rejected_atomically(self) -> None:
        self.refs.set_if_equals(b"refs/heads/old/api", None, SHA_API)
        self.refs.set_if_equals(b"refs/heads/new/api", None, SHA_OTHER)
        list_before = Path(self.refs.tables_list_path).read_bytes()
        state_before = self.refs._read_committed_state()

        with self.assertRaises(RefNameConflictError):
            rename_ref_prefix(
                self.path, b"refs/heads/old/", b"refs/heads/new/"
            )

        self.assertEqual(
            Path(self.refs.tables_list_path).read_bytes(), list_before
        )
        self.assertEqual(self.refs._read_committed_state(), state_before)
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/new/api"), SHA_OTHER
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/old/api"), SHA_API
        )

    def test_parent_and_child_destination_conflicts_are_rejected(self) -> None:
        # Existing parent of a planned destination.
        parent_path = os.path.join(self.temp_dir.name, "parent")
        os.makedirs(parent_path)
        parent_refs = ReftableRefsContainer(parent_path)
        parent_refs.set_if_equals(b"refs/heads/feature", None, SHA_OTHER)
        parent_refs.set_if_equals(b"refs/heads/old/leaf", None, SHA_API)
        with self.assertRaises(RefNameConflictError):
            rename_ref_prefix(
                parent_path, b"refs/heads/old/", b"refs/heads/feature/"
            )
        self.assertEqual(
            parent_refs.read_loose_ref(b"refs/heads/old/leaf"), SHA_API
        )
        self.assertEqual(
            parent_refs.read_loose_ref(b"refs/heads/feature"), SHA_OTHER
        )

        # Existing child of a planned destination.
        child_path = os.path.join(self.temp_dir.name, "child")
        os.makedirs(child_path)
        child_refs = ReftableRefsContainer(child_path)
        child_refs.set_if_equals(
            b"refs/heads/feature/child/leaf", None, SHA_CHILD
        )
        child_refs.set_if_equals(b"refs/heads/old/child", None, SHA_API)
        with self.assertRaises(RefNameConflictError):
            rename_ref_prefix(
                child_path, b"refs/heads/old/", b"refs/heads/feature/"
            )
        self.assertEqual(
            child_refs.read_loose_ref(b"refs/heads/old/child"), SHA_API
        )
        self.assertEqual(
            child_refs.read_loose_ref(b"refs/heads/feature/child/leaf"),
            SHA_CHILD,
        )

    def test_object_id_containing_footer_marker_is_preserved(self) -> None:
        # The binary form of this hex ID ends with 00 00 1c, the byte pattern
        # used by the old heuristic to locate the embedded block footer.
        marker_sha = f"{0x1C:040x}".encode()
        self.assertEqual(len(marker_sha), 40)
        self.refs.set_if_equals(b"refs/heads/trial/marker", None, marker_sha)
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/trial/marker"), marker_sha
        )

        result = rename_ref_prefix(
            self.path, b"refs/heads/trial/", b"refs/heads/release/"
        )
        self.assertEqual(
            result.moved[b"refs/heads/trial/marker"],
            b"refs/heads/release/marker",
        )
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/release/marker"), marker_sha
        )
        self.assertEqual(self.refs[b"refs/heads/release/marker"], marker_sha)

    def test_batch_update_still_buffers_and_commits_as_one_table(self) -> None:
        with self.refs.batch_update():
            self.assertTrue(
                self.refs.set_if_equals(
                    b"refs/heads/batch/a", None, SHA_API
                )
            )
            self.assertTrue(
                self.refs.add_if_new(b"refs/heads/batch/b", SHA_UI)
            )
            self.refs.set_symbolic_ref(b"HEAD", b"refs/heads/batch/a")

        table_names = self.refs._read_tables_list_names()
        self.assertEqual(len(table_names), 1)
        ref_files = [
            name
            for name in os.listdir(self.refs.reftable_dir)
            if name.endswith(".ref")
        ]
        self.assertEqual(ref_files, table_names)

        state = self.refs._read_committed_state()
        self.assertEqual(state[Ref(b"refs/heads/batch/a")], (REF_VALUE_REF, SHA_API))
        self.assertEqual(state[Ref(b"refs/heads/batch/b")], (REF_VALUE_REF, SHA_UI))
        self.assertEqual(
            state[Ref(b"HEAD")], (REF_VALUE_SYMREF, b"refs/heads/batch/a")
        )
        self.assertEqual(self.refs[b"HEAD"], SHA_API)

    def test_string_prefix_and_container_argument_are_supported(self) -> None:
        self.refs.set_if_equals(b"refs/heads/string/group", None, SHA_API)
        result = self.refs.rename_ref_prefix(
            "refs/heads/string/", "refs/heads/renamed-string/"
        )
        self.assertEqual(
            result.moved[b"refs/heads/string/group"],
            b"refs/heads/renamed-string/group",
        )
        result2 = rename_ref_prefix(
            self.refs,
            "refs/heads/renamed-string/",
            "refs/heads/final-string/",
        )
        self.assertEqual(
            result2.moved[b"refs/heads/renamed-string/group"],
            b"refs/heads/final-string/group",
        )


class ReftableMergeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp_dir.name, "bare")
        os.makedirs(self.path)
        self.refs = ReftableRefsContainer(self.path)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_merge_consolidates_tables_and_preserves_latest_values(self) -> None:
        for i in range(20):
            name = f"refs/heads/branch{i:02d}".encode()
            self.refs.set_if_equals(name, None, f"{i + 1:040x}".encode())

        self.refs.set_symbolic_ref(b"HEAD", b"refs/heads/branch00")
        for sha in (SHA_API, SHA_UI, SHA_OTHER):
            self.refs.set_if_equals(b"refs/heads/branch00", None, sha)
        final_sha = SHA_OTHER

        table_count_before = len(self.refs._read_tables_list_names())
        self.assertGreater(table_count_before, 5)

        result = compact_reftable_tables(self.path)
        self.assertEqual(result.merged_table_count, table_count_before)
        self.assertEqual(result.deleted_table_count, table_count_before)
        self.assertEqual(
            [name for name in self.refs._read_tables_list_names()],
            [result.table_name],
        )
        ref_files = [
            name
            for name in os.listdir(self.refs.reftable_dir)
            if name.endswith(".ref")
        ]
        self.assertEqual(ref_files, [result.table_name])

        state = self.refs._read_committed_state()
        self.assertEqual(state[Ref(b"refs/heads/branch00")], (REF_VALUE_REF, final_sha))
        self.assertEqual(self.refs.read_loose_ref(b"HEAD"), b"ref: refs/heads/branch00")
        self.assertEqual(self.refs[b"HEAD"], final_sha)
        self.assertEqual(self.refs[b"refs/heads/branch19"], f"{20:040x}".encode())

        # A second merge is a valid no-op-ish compaction of the one table.
        second = self.refs.merge_tables()
        self.assertEqual(second.merged_table_count, 1)
        self.assertEqual(second.deleted_table_count, 1)
        self.assertEqual(self.refs[b"HEAD"], final_sha)


# Module-level multiprocessing workers must be importable by fork children.
def _merge_overlap_worker(
    path: str, started: mp.Event, allow_finish: mp.Event, queue: mp.Queue
) -> None:
    try:
        original_write = ReftableRefsContainer._write_update_table_file

        def slow_write(self, table_path, updates, update_index):  # type: ignore[no-untyped-def]
            if os.path.basename(table_path).endswith(".merge"):
                started.set()
                if not allow_finish.wait(20):
                    raise RuntimeError("timed out waiting for merge gate")
            return original_write(self, table_path, updates, update_index)

        ReftableRefsContainer._write_update_table_file = slow_write  # type: ignore[assignment]
        result = ReftableRefsContainer(path).merge_tables()
        queue.put(("merge", result))
    except BaseException as exc:  # pragma: no cover - reported by parent
        queue.put(("error", repr(exc)))


def _rename_worker(path: str, queue: mp.Queue) -> None:
    try:
        result = rename_ref_prefix(
            path, b"refs/heads/trial/", b"refs/heads/release/"
        )
        queue.put(("rename", result.moved_count))
    except BaseException as exc:
        queue.put(("rename-error", type(exc).__name__, str(exc)))


def _ordinary_write_worker(path: str, queue: mp.Queue) -> None:
    try:
        refs = ReftableRefsContainer(path)
        ok = refs.set_if_equals(
            b"refs/heads/ordinary", None, b"bb" * 20
        )
        queue.put(("write", ok, refs.read_loose_ref(b"refs/heads/ordinary")))
    except BaseException as exc:
        queue.put(("write-error", repr(exc)))


def _cas_worker(path: str, index: int, queue: mp.Queue) -> None:
    try:
        refs = ReftableRefsContainer(path)
        new_sha = (f"{index + 1:02x}" * 20).encode()
        ok = refs.set_if_equals(
            b"refs/heads/shared", b"0" * 40, new_sha
        )
        queue.put((index, ok, refs.read_loose_ref(b"refs/heads/shared")))
    except BaseException as exc:
        queue.put((index, "error", repr(exc)))


class ReftableConcurrencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp_dir.name, "bare")
        os.makedirs(self.path)
        self.refs = ReftableRefsContainer(self.path)
        for i in range(12):
            self.refs.set_if_equals(
                f"refs/heads/trial/api{i:02d}".encode(),
                None,
                f"{i + 1:040x}".encode(),
            )
        self.refs.set_symbolic_ref(b"HEAD", b"refs/heads/trial/api00")
        self.refs.set_if_equals(b"refs/heads/ordinary", None, b"0" * 40)
        self.refs.set_if_equals(b"refs/heads/shared", None, b"0" * 40)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_merge_runs_online_with_rename_write_and_snapshot(self) -> None:
        ctx = mp.get_context("fork")
        started = ctx.Event()
        allow_finish = ctx.Event()
        queue = ctx.Queue()

        merge_process = ctx.Process(
            target=_merge_overlap_worker,
            args=(self.path, started, allow_finish, queue),
        )
        merge_process.start()
        try:
            self.assertTrue(started.wait(10), "merge did not reach its write phase")

            holder = ReftableRefsContainer(self.path).read_transaction()
            self.assertEqual(
                holder.read_loose_ref(b"HEAD"),
                b"ref: refs/heads/trial/api00",
            )
            self.assertEqual(len(holder.list_refs()), 15)

            rename_process = ctx.Process(
                target=_rename_worker, args=(self.path, queue)
            )
            rename_process.start()
            rename_process.join(30)
            self.assertFalse(rename_process.is_alive())
            self.assertEqual(rename_process.exitcode, 0)

            write_process = ctx.Process(
                target=_ordinary_write_worker, args=(self.path, queue)
            )
            write_process.start()
            write_process.join(30)
            self.assertFalse(write_process.is_alive())
            self.assertEqual(write_process.exitcode, 0)

            allow_finish.set()
            merge_process.join(30)
            self.assertFalse(merge_process.is_alive())
            self.assertEqual(merge_process.exitcode, 0)

            items = []
            while not queue.empty():
                items.append(queue.get(timeout=5))
            kinds = {item[0] for item in items}
            self.assertIn("rename", kinds)
            self.assertIn("write", kinds)
            self.assertIn("merge", kinds)
            write_item = next(item for item in items if item[0] == "write")
            self.assertEqual(write_item[1:], (True, b"bb" * 20))
            merge_item = next(item for item in items if item[0] == "merge")
            self.assertIsInstance(merge_item[1], ReftableMergeResult)

            # The transaction opened before all later commits remains stable.
            self.assertEqual(len(holder.list_refs()), 15)
            self.assertEqual(
                holder.read_loose_ref(b"HEAD"),
                b"ref: refs/heads/trial/api00",
            )
            self.assertEqual(holder.resolve_ref(b"HEAD"), b"0" * 39 + b"1")

            latest = read_reftable_transaction(self.path)
            self.assertEqual(
                latest.read_loose_ref(b"HEAD"),
                b"ref: refs/heads/release/api00",
            )
            self.assertEqual(
                latest.read_loose_ref(b"refs/heads/release/api00"),
                b"0" * 39 + b"1",
            )
            self.assertEqual(
                latest.read_loose_ref(b"refs/heads/ordinary"), b"bb" * 20
            )
            self.assertNotIn(b"refs/heads/trial/api00", latest.allkeys())
        finally:
            allow_finish.set()
            if merge_process.is_alive():
                merge_process.terminate()
                merge_process.join(10)

    def test_concurrent_cas_has_one_linearizable_winner(self) -> None:
        ctx = mp.get_context("fork")
        queue = ctx.Queue()
        processes = [
            ctx.Process(target=_cas_worker, args=(self.path, i, queue))
            for i in range(8)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(30)
            self.assertFalse(process.is_alive())
            self.assertEqual(process.exitcode, 0)

        results = [queue.get(timeout=10) for _ in processes]
        successes = [item for item in results if item[1] is True]
        self.assertEqual(len(successes), 1)
        winner_index = successes[0][0]
        expected_sha = (f"{winner_index + 1:02x}" * 20).encode()
        self.assertEqual(
            self.refs.read_loose_ref(b"refs/heads/shared"), expected_sha
        )

    def test_concurrent_renames_have_one_commit_and_others_see_empty_group(
        self,
    ) -> None:
        ctx = mp.get_context("fork")
        queue = ctx.Queue()
        processes = [
            ctx.Process(target=_rename_worker, args=(self.path, queue))
            for _ in range(4)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(30)
            self.assertFalse(process.is_alive())
            self.assertEqual(process.exitcode, 0)

        results = [queue.get(timeout=10) for _ in processes]
        successes = [item for item in results if item[0] == "rename"]
        failures = [item for item in results if item[0] == "rename-error"]
        self.assertEqual(len(successes), 1)
        self.assertEqual(successes[0][1], 12)
        self.assertEqual(len(failures), 3)
        self.assertTrue(
            all(item[1] == "EmptyRefGroupError" for item in failures)
        )

        latest = read_reftable_transaction(self.path)
        self.assertEqual(
            latest.read_loose_ref(b"HEAD"),
            b"ref: refs/heads/release/api00",
        )
        self.assertEqual(
            {name for name in latest.list_refs() if name.startswith(b"refs/heads/release/")},
            {
                f"refs/heads/release/api{i:02d}".encode()
                for i in range(12)
            },
        )


# Deterministic fault-injection workers.  os._exit leaves whatever partial
# files the chosen stage produced and releases flock via process death.
def _fault_rename_worker(path: str, fault: str) -> None:
    original_write = ReftableRefsContainer._write_update_table_file
    original_list = ReftableRefsContainer._write_tables_list_atomic

    def slow_write(self, table_path, updates, update_index):  # type: ignore[no-untyped-def]
        original_write(self, table_path, updates, update_index)
        if fault == "during_table_write":
            os._exit(18)

    def list_before(self, names):  # type: ignore[no-untyped-def]
        if fault == "before_list_commit":
            os._exit(17)
        return original_list(self, names)

    def list_after(self, names):  # type: ignore[no-untyped-def]
        original_list(self, names)
        if fault == "after_list_commit":
            os._exit(19)

    ReftableRefsContainer._write_update_table_file = slow_write  # type: ignore[assignment]
    ReftableRefsContainer._write_tables_list_atomic = (  # type: ignore[assignment]
        list_after if fault == "after_list_commit" else list_before
    )
    rename_ref_prefix(path, b"refs/heads/trial/", b"refs/heads/release/")


def _fault_merge_worker(path: str, fault: str) -> None:
    refs = ReftableRefsContainer(path)
    original_write = ReftableRefsContainer._write_update_table_file
    original_list = ReftableRefsContainer._write_tables_list_atomic
    real_remove = os.remove
    removed = {"count": 0}

    def slow_write(self, table_path, updates, update_index):  # type: ignore[no-untyped-def]
        original_write(self, table_path, updates, update_index)
        if fault == "during_table_write":
            os._exit(21)

    def list_before(self, names):  # type: ignore[no-untyped-def]
        if fault == "before_list_commit":
            os._exit(22)
        return original_list(self, names)

    def list_after(self, names):  # type: ignore[no-untyped-def]
        original_list(self, names)
        if fault == "after_list_commit":
            os._exit(23)

    def fake_remove(target, *args, **kwargs):  # type: ignore[no-untyped-def]
        real_remove(target, *args, **kwargs)
        removed["count"] += 1
        if fault == "during_delete" and removed["count"] >= 3:
            os._exit(24)

    ReftableRefsContainer._write_update_table_file = slow_write  # type: ignore[assignment]
    ReftableRefsContainer._write_tables_list_atomic = (  # type: ignore[assignment]
        list_after if fault == "after_list_commit" else list_before
    )
    if fault == "during_delete":
        os.remove = fake_remove  # type: ignore[assignment]
    refs.merge_tables()


class ReftableCrashRecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.ctx = mp.get_context("fork")

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _graph(self, path: str) -> dict[bytes, bytes]:
        transaction = read_reftable_transaction(path)
        return {
            bytes(name): transaction.read_loose_ref(name)
            for name in transaction.list_refs()
        }

    def test_rename_faults_leave_complete_old_or_new_graph(self) -> None:
        old_graph = {
            b"HEAD": b"ref: refs/heads/trial/api",
            b"refs/heads/alias": b"ref: refs/heads/trial/ui",
            b"refs/heads/other": SHA_OTHER,
            b"refs/heads/trial/api": SHA_API,
            b"refs/heads/trial/ui": SHA_UI,
        }
        new_graph = {
            b"HEAD": b"ref: refs/heads/release/api",
            b"refs/heads/alias": b"ref: refs/heads/release/ui",
            b"refs/heads/other": SHA_OTHER,
            b"refs/heads/release/api": SHA_API,
            b"refs/heads/release/ui": SHA_UI,
        }

        for fault, expected in (
            ("during_table_write", old_graph),
            ("before_list_commit", old_graph),
            ("after_list_commit", new_graph),
        ):
            with self.subTest(fault=fault):
                path = os.path.join(self.temp_dir.name, fault)
                os.makedirs(path)
                refs = ReftableRefsContainer(path)
                refs.set_if_equals(b"refs/heads/trial/api", None, SHA_API)
                refs.set_if_equals(b"refs/heads/trial/ui", None, SHA_UI)
                refs.set_symbolic_ref(b"HEAD", b"refs/heads/trial/api")
                refs.set_symbolic_ref(
                    b"refs/heads/alias", b"refs/heads/trial/ui"
                )
                refs.set_if_equals(b"refs/heads/other", None, SHA_OTHER)

                process = self.ctx.Process(
                    target=_fault_rename_worker, args=(path, fault)
                )
                process.start()
                process.join(30)
                self.assertFalse(process.is_alive())
                self.assertEqual(process.exitcode, {"during_table_write": 18,
                                                  "before_list_commit": 17,
                                                  "after_list_commit": 19}[fault])
                self.assertEqual(self._graph(path), expected)

                # The reopened repository is immediately writable/mergeable.
                reopened = ReftableRefsContainer(path)
                reopened.set_if_equals(
                    b"refs/heads/after-crash", None, SHA_NEW
                )
                reopened.merge_tables()
                self.assertEqual(
                    reopened.read_loose_ref(b"refs/heads/after-crash"), SHA_NEW
                )

    def test_merge_faults_do_not_change_reference_graph(self) -> None:
        for fault in (
            "during_table_write",
            "before_list_commit",
            "after_list_commit",
            "during_delete",
        ):
            with self.subTest(fault=fault):
                path = os.path.join(self.temp_dir.name, f"merge-{fault}")
                os.makedirs(path)
                refs = ReftableRefsContainer(path)
                for i in range(20):
                    name = f"refs/heads/b{i:02d}".encode()
                    refs.set_if_equals(name, None, f"{i + 1:040x}".encode())
                refs.set_symbolic_ref(b"HEAD", b"refs/heads/b00")
                before = self._graph(path)

                process = self.ctx.Process(
                    target=_fault_merge_worker, args=(path, fault)
                )
                process.start()
                process.join(30)
                self.assertFalse(process.is_alive())
                expected_code = {
                    "during_table_write": 21,
                    "before_list_commit": 22,
                    "after_list_commit": 23,
                    "during_delete": 24,
                }[fault]
                self.assertEqual(process.exitcode, expected_code)
                self.assertEqual(self._graph(path), before)

                reopened = ReftableRefsContainer(path)
                result = reopened.merge_tables()
                self.assertGreaterEqual(result.reference_count, 21)
                self.assertEqual(
                    reopened.read_loose_ref(b"HEAD"),
                    b"ref: refs/heads/b00",
                )
                self.assertEqual(reopened[b"HEAD"], b"0" * 39 + b"1")


if __name__ == "__main__":
    unittest.main()
