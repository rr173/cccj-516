# test_binary_patch.py -- Tests for the streaming tree-level binary patch interface
#
# Copyright (C) 2026 Binary Patch Interface Contributors
#
# SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-or-later
# Dulwich is dual-licensed under the Apache License, Version 2.0 and the GNU
# General Public License as published by the Free Software Foundation; version 2.0
# or (at your option) any later version. You can redistribute it and/or
# modify it under the terms of either of these two licenses.

"""End-to-end tests for :mod:`dulwich.binary_patch`.

These tests build real Git repositories and ``git diff --binary`` patches with
the system ``git`` binary, then assert that the streaming interface returns
exactly the root tree id that ``git apply`` + ``git write-tree`` produces.
They also cover corruption reporting, base-tree mismatch, atomic object-store
behaviour and same-process reuse.

The 100 MiB memory-budget workload is exercised by a separate performance
driver (see the task verification notes); the unit tests here stay small.
"""

from __future__ import annotations

import base64
import hashlib
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from dulwich.binary_patch import (  # noqa: E402
    BaseTreeMismatch,
    PatchCorruptError,
    apply_binary_patch,
    apply_binary_patch_detailed,
    main as cli_main,
)

GIT = shutil.which("git")
HAS_GIT = GIT is not None

# Git's own base-85 alphabet marker scheme (see dulwich/patch.py).
_B85_ALPHABET = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_B85_VALUE = {c: i for i, c in enumerate(_B85_ALPHABET)}


def git_base85_line(chunk: bytes) -> bytes:
    """Encode one <=52-byte compressed chunk as a Git base85 patch line."""
    length = len(chunk)
    if length <= 26:
        marker = chr(ord("A") + length - 1).encode()
    else:
        marker = chr(ord("a") + length - 27).encode()
    padded = chunk + b"\x00" * ((-length) % 4)
    return marker + base64.b85encode(padded)


def make_binary_block(kind: bytes, payload: bytes) -> bytes:
    """Build a complete ``literal/delta N`` fragment with base85 lines."""
    compressed = zlib_compress(payload)
    lines = [f"{kind.decode()} {len(payload)}".encode()]
    for i in range(0, len(compressed), 52):
        lines.append(git_base85_line(compressed[i : i + 52]))
    return b"\n".join(lines) + b"\n\n"


def zlib_compress(data: bytes) -> bytes:
    import zlib

    return zlib.compress(data, 6)


def xorshift_bytes(n: int, seed: int) -> bytes:
    out = bytearray(n)
    x = seed & 0xFFFFFFFF or 1
    for i in range(n):
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        x &= 0xFFFFFFFF
        out[i] = (x >> 8) & 0xFF
    return bytes(out)


@unittest.skipUnless(HAS_GIT, "git binary required for patch fixtures")
class BinaryPatchTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="gbp-test-"))
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        self.env = dict(os.environ)
        self.env["GIT_CONFIG_GLOBAL"] = os.devnull
        self.env["GIT_CONFIG_SYSTEM"] = os.devnull
        self._git(["init", "-q", "-b", "main"], cwd=self.repo)
        self._git(["config", "user.email", "test@example.invalid"], cwd=self.repo)
        self._git(["config", "user.name", "Test"], cwd=self.repo)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- helpers ------------------------------------------------------------

    def _git(self, args, cwd=None, check=True, stdout_path=None):
        cwd = str(cwd or self.repo)
        if stdout_path is not None:
            with open(stdout_path, "wb") as out:
                p = subprocess.run(
                    [GIT, *args], cwd=cwd, env=self.env, stdout=out, stderr=subprocess.PIPE
                )
        else:
            p = subprocess.run(
                [GIT, *args], cwd=cwd, env=self.env, capture_output=True
            )
        if check and p.returncode != 0:
            raise AssertionError(
                f"git {args} failed in {cwd}: {p.stderr.decode(errors='replace')}"
            )
        return p

    def write_file(self, rel: str, data: bytes, mode: int | None = None) -> Path:
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        if mode is not None:
            path.chmod(mode)
        return path

    def commit_base(self) -> str:
        self._git(["add", "-A"])
        self._git(["commit", "-qm", "base"])
        return self._git(["rev-parse", "HEAD^{tree}"]).stdout.decode().strip()

    def base_commit(self) -> str:
        return self._git(["rev-parse", "HEAD"]).stdout.decode().strip()

    def make_bare(self, name: str = "bare.git") -> Path:
        bare = self.tmp / name
        subprocess.run(
            [GIT, "clone", "-q", "--bare", str(self.repo), str(bare)],
            env=self.env,
            check=True,
        )
        return bare

    def make_patch(self, base_tree: str, patch_name: str, *extra: str) -> Path:
        self._git(["add", "-A"])
        patch_path = self.tmp / patch_name
        self._git(
            ["diff", "--cached", "--binary", *extra, base_tree],
            stdout_path=patch_path,
        )
        return patch_path

    def write_tree(self) -> str:
        return self._git(["write-tree"]).stdout.decode().strip()

    def git_apply_oracle(self, bare: Path, base_commit: str, patch: Path) -> str:
        """Apply the patch in a fresh checkout and return git's write-tree id."""
        checkout = self.tmp / "oracle-checkout"
        subprocess.run(
            [GIT, "clone", "-q", str(bare), str(checkout)],
            env=self.env,
            check=True,
        )
        self._git(["checkout", "-q", base_commit], cwd=checkout)
        p = self._git(
            ["apply", "--whitespace=nowarn", str(patch)], cwd=checkout, check=False
        )
        if p.returncode != 0:
            raise AssertionError(
                f"git apply failed for oracle patch: {p.stderr.decode(errors='replace')}"
            )
        self._git(["add", "-A"], cwd=checkout)
        return self._git(["write-tree"], cwd=checkout).stdout.decode().strip()

    def object_ids(self, bare: Path) -> set[str]:
        sys.path.insert(0, str(_ROOT))
        from dulwich.repo import Repo

        r = Repo(str(bare))
        return set(r.object_store)

    def loose_files(self, bare: Path) -> set[str]:
        root = bare / "objects"
        return {
            str(p.relative_to(root))
            for p in root.rglob("*")
            if p.is_file() and "/pack/" not in str(p.relative_to(root))
        }

    # -- scenarios ----------------------------------------------------------

    def _build_matrix(self) -> tuple[str, str, Path, Path, str]:
        # Base state.
        self.write_file("bin_mod_delta.dat", bytes(range(256)) * 16)
        self.write_file("bin_mod_lit.dat", xorshift_bytes(200, 12345))
        self.write_file("bin_del.dat", b"\x00\x01\x02delete me\n" * 20)
        self.write_file("mode_only.bin", xorshift_bytes(100, 999), 0o644)
        self.write_file("dir with space/f i l e.bin", b"spaced path\x00\n" * 10)
        self.write_file("keep.txt", b"untouched\n")
        base_tree = self.commit_base()
        base_commit = self.base_commit()
        bare = self.make_bare()

        # Target state.
        self.write_file("bin_mod_delta.dat", bytes(range(256)) * 16 + b"APPENDED-DELTA\n")
        self.write_file("bin_mod_lit.dat", xorshift_bytes(200, 54321))
        (self.repo / "bin_del.dat").unlink()
        self.write_file("bin_add.dat", xorshift_bytes(500, 777) + b"\x00\x00")
        (self.repo / "mode_only.bin").chmod(0o755)
        self.write_file(
            "dir with space/f i l e.bin", b"spaced path\x00 changed\n" * 10
        )
        self.write_file("newdir/deep/x.bin", b"deep new\x00" * 20)
        patch = self.make_patch(base_tree, "matrix.patch")
        expected = self.write_tree()
        return base_tree, base_commit, bare, patch, expected  # type: ignore[return-value]

    def test_matrix_matches_git_tree_id(self) -> None:
        base_tree, base_commit, bare, patch, expected = self._build_matrix()
        oracle = self.git_apply_oracle(bare, base_commit, patch)
        self.assertEqual(oracle, expected)

        tree = apply_binary_patch(str(bare), open(patch, "rb"), base_tree)
        self.assertEqual(tree, expected)
        # The returned tree must be readable through Dulwich in the same repo.
        from dulwich.repo import Repo

        r = Repo(str(bare))
        root = r.object_store[tree.encode()]
        entries = {n.decode(): (m, s.decode()) for n, (m, s) in root._entries.items()}
        self.assertEqual(entries["bin_add.dat"][0], 0o100644)
        self.assertEqual(entries["mode_only.bin"][0], 0o100755)
        self.assertIn("newdir", entries)
        self.assertEqual(entries["dir with space"][0], 0o040000)

        # Detailed result lists every change.
        result = apply_binary_patch_detailed(
            str(bare), patch.read_bytes(), base_tree
        )
        paths = {c.path for c in result.changes}
        self.assertIn(b"bin_add.dat", paths)
        self.assertIn(b"bin_del.dat", paths)
        self.assertIn(b"newdir/deep/x.bin", paths)
        self.assertIn(b"dir with space/f i l e.bin", paths)
        self.assertEqual(result.tree, expected)

    def test_mixed_text_and_binary_patch(self) -> None:
        self.write_file("small.bin", bytes(range(256)) * 4)
        self.write_file("sub/med.bin", b"hello binary world\n" * 100)
        self.write_file("exec.sh", b"#!/bin/sh\necho base\n", 0o755)
        self.write_file("del.txt", b"about to be deleted\n" * 10)
        self.write_file("dir/nested/data.dat", b"nested base content\n" * 50)
        base_tree = self.commit_base()
        base_commit = self.base_commit()
        bare = self.make_bare()

        self.write_file("small.bin", bytes(range(256)) * 4 + b"TAIL-MODIFIED\n")
        self.write_file("sub/med.bin", b"hello binary world\n" * 99 + b"CHANGED\n")
        self.write_file("exec.sh", b"#!/bin/sh\necho modified\n", 0o644)
        (self.repo / "del.txt").unlink()
        self.write_file("dir/nested/data.dat", b"nested base content\n" * 40 + b"extra\n")
        patch = self.make_patch(base_tree, "mixed.patch")
        expected = self.write_tree()
        oracle = self.git_apply_oracle(bare, base_commit, patch)
        self.assertEqual(oracle, expected)

        tree = apply_binary_patch(str(bare), open(patch, "rb"), base_tree)
        self.assertEqual(tree, expected)

    def test_accepts_stream_bytes_path_and_shim_imports(self) -> None:
        base_tree, _bc, bare, patch, expected = self._build_matrix()

        # Read-once file stream.
        with open(patch, "rb") as stream:
            tree1 = apply_binary_patch(bare, stream, base_tree)
        self.assertEqual(tree1, expected)

        # Bytes and BytesIO.
        data = patch.read_bytes()
        self.assertEqual(apply_binary_patch(bare, data, base_tree), expected)
        self.assertEqual(apply_binary_patch(bare, io.BytesIO(data), base_tree), expected)

        # Path-like / str path.
        self.assertEqual(apply_binary_patch(bare, str(patch), base_tree), expected)
        self.assertEqual(apply_binary_patch(bare, patch, base_tree), expected)

        # Top-level convenience shims.
        import binary_patch as shim  # noqa: E402
        import git_binary_patch as shim2  # noqa: E402

        self.assertEqual(
            shim.apply_binary_patch(bare, io.BytesIO(data), base_tree), expected
        )
        self.assertEqual(
            shim2.apply_git_binary_patch(bare, io.BytesIO(data), base_tree), expected
        )

    def test_cli_success_and_corrupt_exit_code(self) -> None:
        base_tree, _bc, bare, patch, expected = self._build_matrix()
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--repo", str(bare), "--base-tree", base_tree, str(patch)])
        self.assertEqual(rc, 0)
        self.assertEqual(buf.getvalue().strip(), expected)

        bad = self.tmp / "bad.patch"
        bad.write_bytes(patch.read_bytes()[:-120])
        err = io.StringIO()
        with redirect_stderr(err):
            rc = cli_main(["--repo", str(bare), "--base-tree", base_tree, str(bad)])
        self.assertEqual(rc, 2)
        self.assertIn("corrupt", err.getvalue())

    # -- corruption reporting ----------------------------------------------

    def test_truncated_tail_reported_corrupt_and_atomic(self) -> None:
        base_tree, _bc, bare, patch, _expected = self._build_matrix()
        original_ids = self.object_ids(bare)
        original_loose = self.loose_files(bare)
        data = patch.read_bytes()

        # Cuts deep enough to remove part of the last file's compressed/base85
        # payload (a one-byte trim of the final blank line is still valid).
        for cut in (30, 120, 400):
            broken = self.tmp / f"trunc-{cut}.patch"
            broken.write_bytes(data[: len(data) - cut])
            with self.assertRaises(PatchCorruptError):
                with open(broken, "rb") as broken_stream:
                    apply_binary_patch(str(bare), broken_stream, base_tree)
            # No partial objects may have reached the real store.
            self.assertEqual(self.object_ids(bare), original_ids)
            self.assertEqual(self.loose_files(bare), original_loose)
            leftovers = [p.name for p in bare.iterdir() if p.name.startswith(".gbp-stage-")]
            self.assertEqual(leftovers, [])

        # Trimming only trailing newline bytes leaves a valid patch.
        trimmed = self.tmp / "trimmed.patch"
        trimmed.write_bytes(data.rstrip(b"\n") + b"\n")
        tree = apply_binary_patch(str(bare), open(trimmed, "rb"), base_tree)
        self.assertEqual(tree, _expected)

        # The same process can still apply a legal patch afterwards.
        with open(patch, "rb") as patch_stream:
            tree = apply_binary_patch(str(bare), patch_stream, base_tree)
        self.assertEqual(tree, _expected)

    def test_bad_length_and_bad_base85_reported_corrupt(self) -> None:
        base_tree, _bc, bare, patch, _expected = self._build_matrix()
        data = patch.read_bytes()

        # Declared length wrong on the first literal block.
        mutated = data.replace(b"literal 502\n", b"literal 503\n", 1)
        self.assertNotEqual(mutated, data)
        bad_len = self.tmp / "bad-len.patch"
        bad_len.write_bytes(mutated)
        with self.assertRaises(PatchCorruptError):
            apply_binary_patch(str(bare), open(bad_len, "rb"), base_tree)

        # Flip a base85 payload character in the first binary data line.
        marker = b"zcmV<S0SW#@`Mo0T=h52lh#mLI9!e`Uj3^KykU@p~yPrcCl^y(g>v~Pabf2RKzEEpO"
        idx = data.index(marker) + 5
        flipped = bytearray(data)
        flipped[idx] = ord("A") if flipped[idx] != ord("A") else ord("B")
        bad_b85 = self.tmp / "bad-b85.patch"
        bad_b85.write_bytes(bytes(flipped))
        with self.assertRaises(PatchCorruptError):
            apply_binary_patch(str(bare), open(bad_b85, "rb"), base_tree)

    def test_delta_out_of_range_reported_corrupt(self) -> None:
        # Base repository with a 16-byte original file.
        self.write_file("evil.bin", b"0123456789abcdef")
        base_tree = self.commit_base()
        base_blob = self._git(["rev-parse", "HEAD:evil.bin"]).stdout.decode().strip()
        bare = self.make_bare("evil.git")

        # Malicious forward delta: source size 16, target 10, one COPY of
        # length 100 at offset 0 -> reads far outside the original.
        import zlib

        delta = bytes([16, 10, 0x90, 100])  # varint(16), varint(10), copy op
        block = make_binary_block(b"delta", delta)
        patch = (
            b"diff --git a/evil.bin b/evil.bin\n"
            + f"index {base_blob}..{'1' * 40} 100644\n".encode()
            + b"GIT binary patch\n"
            + block
        )
        evil_patch = self.tmp / "evil-delta.patch"
        evil_patch.write_bytes(patch)

        before = self.object_ids(bare)
        with self.assertRaises(PatchCorruptError) as ctx:
            apply_binary_patch(str(bare), open(evil_patch, "rb"), base_tree)
        self.assertIn("outside", str(ctx.exception))
        self.assertEqual(self.object_ids(bare), before)
        self.assertEqual(
            [p.name for p in bare.iterdir() if p.name.startswith(".gbp-stage-")], []
        )

        # A well-formed delta on the same base still works in-process.
        good_delta = self._build_good_append_delta()
        good_patch = self.tmp / "good-delta.patch"
        good_patch.write_bytes(good_delta)
        tree = apply_binary_patch(str(bare), open(good_patch, "rb"), base_tree)
        from dulwich.repo import Repo

        r = Repo(str(bare))
        entry = r.object_store[tree.encode()][b"evil.bin"]
        blob = r.object_store[entry[1]]
        self.assertEqual(blob.data, b"0123456789abcdef-appended!")

    def _build_good_append_delta(self) -> bytes:
        """Build a valid delta patch that appends 12 bytes to evil.bin."""
        base = b"0123456789abcdef"
        new = base + b"-appended!"  # 10 bytes
        # Delta: copy all 16 source bytes (length high byte only encoding)
        # then insert the 10 literal bytes.
        import zlib

        def varint(v: int) -> bytes:
            out = bytearray()
            while True:
                b = v & 0x7F
                v >>= 7
                if v:
                    out.append(b | 0x80)
                else:
                    out.append(b)
                    return bytes(out)

        delta = varint(len(base)) + varint(len(new))
        # Copy offset=0, length=16 = 0x0010: the low length byte (0x10) is
        # present, the high byte is zero and omitted.
        delta += bytes([0x80 | 0x10, len(base) & 0xFF])
        delta += bytes([len(new) - len(base)])  # literal opcode = 10
        delta += new[len(base) :]
        new_blob = hashlib.sha1(b"blob %d\0" % len(new) + new).hexdigest()
        base_blob = hashlib.sha1(b"blob %d\0" % len(base) + base).hexdigest()
        block = make_binary_block(b"delta", delta)
        return (
            b"diff --git a/evil.bin b/evil.bin\n"
            + f"index {base_blob}..{new_blob} 100644\n".encode()
            + b"GIT binary patch\n"
            + block
        )

    # -- base mismatch ------------------------------------------------------

    def test_wrong_base_tree_reports_mismatch(self) -> None:
        base_tree, _bc, bare, patch, expected = self._build_matrix()
        # The expected (target) tree is a valid stored tree but is not the
        # base the patch was generated from: the first section adds a file
        # that already exists there.
        with self.assertRaises(BaseTreeMismatch):
            apply_binary_patch(str(bare), open(patch, "rb"), expected)

    def test_preimage_id_mismatch_reports_base_mismatch(self) -> None:
        # Two different base contents for the same path.
        self.write_file("f.bin", b"a" * 64)
        tree1 = self.commit_base()

        # Patch generated against tree1: f.bin -> b'b'*64.
        self.write_file("f.bin", b"b" * 64)
        patch1 = self.make_patch(tree1, "p1.patch")
        target_tree1 = self.write_tree()

        # Build a second base tree where f.bin has unrelated content.
        self.write_file("f.bin", b"c" * 64)
        self._git(["add", "-A"])
        tree2 = self._git(["write-tree"]).stdout.decode().strip()

        # Clone only after both trees/objects exist so tree2 is readable.
        bare = self.make_bare("mismatch.git")
        before = self.object_ids(bare)
        with self.assertRaises(BaseTreeMismatch) as ctx:
            apply_binary_patch(str(bare), open(patch1, "rb"), tree2)
        self.assertIn("does not match base tree", str(ctx.exception))
        self.assertEqual(self.object_ids(bare), before)

        # The patch still applies cleanly against its true base in-process.
        tree = apply_binary_patch(str(bare), open(patch1, "rb"), tree1)
        self.assertEqual(tree, target_tree1)

    # -- chained uploads in one process -------------------------------------

    def test_chained_patches_and_reuse(self) -> None:
        self.write_file("chain.bin", b"v1\n" * 10)
        base = self.commit_base()
        bare = self.make_bare("chain.git")

        self.write_file("chain.bin", b"v2\n" * 10)
        p1 = self.make_patch(base, "chain1.patch")
        t1_expected = self.write_tree()
        t1 = apply_binary_patch(str(bare), open(p1, "rb"), base)
        self.assertEqual(t1, t1_expected)

        self.write_file("chain.bin", b"v3\n" * 10)
        p2 = self.make_patch(t1_expected, "chain2.patch")
        t2_expected = self.write_tree()
        t2 = apply_binary_patch(str(bare), open(p2, "rb"), t1)
        self.assertEqual(t2, t2_expected)

        from dulwich.repo import Repo

        r = Repo(str(bare))
        data = r.object_store[r.object_store[t2.encode()][b"chain.bin"][1]].data
        self.assertEqual(data, b"v3\n" * 10)


if __name__ == "__main__":
    unittest.main(verbosity=2)
