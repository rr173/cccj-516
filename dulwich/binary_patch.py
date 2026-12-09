# binary_patch.py -- Apply standard Git binary patches directly to a tree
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
# License for the specific language governing permissions and limitations under
# the License.
#
# You should have received a copy of the licenses; if not, see
# <http://www.gnu.org/licenses/> for a copy of the GNU General Public License
# and <http://www.apache.org/licenses/LICENSE-2.0> for a copy of the Apache
# License, Version 2.0.

"""Apply a standard ``git diff --binary`` patch onto a stored Git tree.

This module is the object-store-only counterpart of
:func:`dulwich.patch.apply_patches`.  It is designed for a build service that
holds a SHA-1 bare repository and receives a read-once byte stream containing a
Git binary patch together with the id of the base tree the patch was generated
from.  It never checks out files, never reads or writes an index and never
moves a branch or ref.

Public entry points
-------------------

:func:`apply_binary_patch`
    Apply the whole patch stream to ``base_tree`` and return the hex id of the
    resulting root tree, which is immediately readable from the same bare
    repository through Dulwich (or ``git cat-file``).

:func:`apply_binary_patch_detailed`
    Same operation, but returns a :class:`PatchApplyResult` with the tree id
    and the list of path changes.

The implementation is streaming end to end:

* patch lines are read one at a time from the caller's stream;
* Git's base-85 lines are decoded in small chunks and fed to a zlib
  decompressor;
* literal payloads are hashed and re-compressed into loose objects while being
  spooled to a temporary file -- a 100 MiB incompressible artifact never
  resides in memory;
* binary deltas are parsed from a spooled instruction stream and copied from
  the base blob through a bounded random-access source with explicit range
  checks;
* new blobs and trees are written into a staging directory inside the
  repository and published into ``objects/`` with hard links only after the
  entire upload has been applied and validated.  Any rejection removes the
  staging directory, so the real object store cannot be left with a subset of
  the new objects.

Error model
-----------

:class:`PatchCorruptError`
    The patch stream is structurally broken: truncated compressed data, a
    decoded length that disagrees with a ``literal``/``delta`` header, invalid
    base-85/zlib data, a malformed delta, or a delta copy that reads outside
    the original file.

:class:`BaseTreeMismatch`
    The patch is structurally complete but its pre-image object id (or mode)
    does not match the entry found in the specified base tree, or the base
    tree itself does not exist.

:class:`PatchUnsupportedError`
    The patch uses a feature this interface does not handle (for example a
    ``Binary files differ`` marker without actual binary data).
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import io
import os
import re
import shutil
import stat
import struct
import sys
import tempfile
import uuid
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, BinaryIO

from .objects import Blob, Commit, Tree, key_entry, serialize_tree
from .patch import PatchHunk, apply_patch_hunks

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

#: SHA-1 id of the canonical empty tree.
EMPTY_TREE_SHA = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"

#: SHA-1 id of the canonical empty blob.
EMPTY_BLOB_SHA = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"

#: Chunk size used for all streaming file / zlib / source operations.
CHUNK = 1 << 20  # 1 MiB

#: Base blobs at or below this size are served from memory; larger loose blobs
#: are streamed to a spool file first so delta random access stays bounded.
DEFAULT_MAX_INMEMORY_SOURCE = 4 << 20  # 4 MiB

_HUNK_RE = re.compile(rb"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
_HEX40_RE = re.compile(rb"^[0-9a-fA-F]{40}$")


class BinaryPatchError(Exception):
    """Base class for all errors raised by this interface."""


class PatchCorruptError(BinaryPatchError):
    """The uploaded patch is damaged or internally inconsistent."""


class BaseTreeMismatch(BinaryPatchError):
    """The patch does not correspond to the specified base tree."""

    def __init__(
        self,
        message: str,
        *,
        path: bytes | str | None = None,
        expected: str | None = None,
        actual: str | None = None,
    ) -> None:
        super().__init__(message)
        self.path = path
        self.expected = expected
        self.actual = actual


class PatchUnsupportedError(BinaryPatchError):
    """The patch is valid Git output but uses an unsupported feature."""


@dataclass
class PatchChange:
    """One path change produced by an upload."""

    path: bytes
    mode: int | None
    sha: str | None  # None means the path was deleted


@dataclass
class PatchApplyResult:
    """Result of :func:`apply_binary_patch_detailed`."""

    tree: str
    changes: list[PatchChange] = field(default_factory=list)
    objects_written: int = 0


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _line_body(line: bytes) -> bytes:
    """Return a readline line without its LF terminator.

    Only the record terminator LF is removed: a CR that is part of the file
    content (e.g. CRLF data or a random binary line ending in 0x0d) must be
    preserved.  Standard ``git diff`` output is LF-delimited.
    """
    if line.endswith(b"\n"):
        return line[:-1]
    return line


def _split_nl_keepends(data: bytes) -> list[bytes]:
    """Split file content into lines keeping the ``\\n`` endings.

    Unlike ``bytes.splitlines`` this only splits on LF, matching Git's hunk
    line model so that control bytes such as VT/FF in binary-ish content are
    not treated as line boundaries.
    """
    if not data:
        return []
    parts = data.split(b"\n")
    if data.endswith(b"\n"):
        # The final empty element is the terminator of the last real line.
        return [part + b"\n" for part in parts[:-1]]
    return [part + b"\n" for part in parts[:-1]] + [parts[-1]]


def _normalize_hex_id(value: str | bytes) -> str:
    """Normalize a hex object id (or 20 raw bytes) to lowercase 40-char hex."""
    if isinstance(value, str):
        value = value.encode("ascii")
    if not isinstance(value, (bytes, bytearray)):
        raise BinaryPatchError(f"Invalid object id: {value!r}")
    value = bytes(value)
    if len(value) == 20:
        return binascii.hexlify(value).decode("ascii")
    if len(value) == 40 and _HEX40_RE.match(value):
        return value.lower().decode("ascii")
    raise BinaryPatchError(f"Invalid SHA-1 object id: {value!r}")


def _is_zero_hex(text: bytes | str | None) -> bool:
    if text is None:
        return False
    if isinstance(text, str):
        text = text.encode("ascii")
    return len(text) > 0 and all(c in b"0" for c in text)


def _strip_one_prefix(path: bytes) -> bytes:
    """Strip the single ``a/``/``b/`` style prefix component (``-p1``)."""
    if path.startswith(b"/"):
        raise PatchCorruptError(f"Absolute patch path is not allowed: {path!r}")
    head, sep, tail = path.partition(b"/")
    if not sep or not tail:
        raise PatchCorruptError(f"Patch path lacks the a/ b/ prefix: {path!r}")
    return tail


def _validate_repo_path(path: bytes) -> bytes:
    """Validate a repository-relative path coming from an untrusted patch."""
    if not path or b"\x00" in path:
        raise PatchCorruptError(f"Invalid patch path: {path!r}")
    for part in path.split(b"/"):
        if part in (b"", b".", b".."):
            raise PatchCorruptError(f"Unsafe path component in {path!r}")
        if part == b".git":
            raise PatchCorruptError(f"Refusing to touch .git path: {path!r}")
    return path


def _unquote_name(name: bytes) -> bytes:
    """Unquote a C-style quoted Git path; plain names pass through."""
    # Imported lazily: dulwich.patch is part of the same runtime dependency.
    from .patch import _unquote_name as _dulwich_unquote_name

    try:
        return _dulwich_unquote_name(name)
    except ValueError as exc:
        raise PatchCorruptError(f"Malformed quoted path {name!r}: {exc}") from exc


def _parse_diff_header_paths(line: bytes) -> tuple[bytes | None, bytes | None]:
    """Parse the ``a/old b/new`` pair from a ``diff --git`` line."""
    from .patch import _parse_git_diff_header_paths

    try:
        return _parse_git_diff_header_paths(line)
    except Exception as exc:  # defensive: never let a parser oddity escape raw
        raise PatchCorruptError(f"Malformed diff header {line!r}: {exc}") from exc


def _parse_file_line_path(text: bytes) -> bytes:
    """Parse the path part of a ``---``/``+++`` line (dropping timestamp)."""
    from .patch import _parse_file_line_path as _dulwich_parse

    try:
        return _dulwich_parse(text)
    except ValueError as exc:
        raise PatchCorruptError(f"Malformed file header path {text!r}: {exc}") from exc


# ---------------------------------------------------------------------------
# Streaming base-85 -> zlib -> consumer pipeline
# ---------------------------------------------------------------------------


class _GitBlobHasher:
    """Consumer that computes the Git blob object id of the byte stream.

    The Git object id is ``SHA-1(b"blob <size>\\0" + content)``; the size is
    supplied either from a ``literal`` header or by the delta applier once it
    has parsed the delta target size.
    """

    def __init__(self) -> None:
        self._h = hashlib.sha1()
        self.size = 0
        self._header = False

    def set_declared_size(self, size: int) -> None:
        if not self._header:
            self._h.update(b"blob " + str(size).encode("ascii") + b"\0")
            self._header = True

    def write(self, data: bytes) -> None:
        if data:
            if not self._header:
                # Defensive: hash raw content if no size was announced; the
                # callers always announce the size before/while streaming.
                self.set_declared_size(self.size + len(data))
            self._h.update(data)
            self.size += len(data)

    def hexdigest(self) -> str:
        return self._h.hexdigest()


class _FileConsumer:
    """Consumer that writes decompressed bytes to a buffered file."""

    def __init__(self, fh: BinaryIO) -> None:
        self._fh = fh
        self.count = 0

    def write(self, data: bytes) -> None:
        if data:
            self._fh.write(data)
            self.count += len(data)


class _BlockDecoder:
    """Decode one Git binary fragment: Git base85 lines -> zlib stream.

    The decoded base-85 line payloads are concatenated (they are slices of one
    zlib stream) and fed to a ``zlib.decompressobj`` in ~1 MiB batches.
    """

    def __init__(self, expected_length: int, consumer: object) -> None:
        self.expected_length = expected_length
        self.consumer = consumer
        self._z = zlib.decompressobj()
        self._compressed = bytearray()
        self.decoded_length = 0
        self.lines = 0

    def feed_b85_line(self, line: bytes) -> None:
        self.lines += 1
        if len(line) < 2:
            raise PatchCorruptError("Empty or truncated base85 data line")
        marker = line[0]
        if 65 <= marker <= 90:  # A-Z -> 1..26
            declared = marker - 65 + 1
        elif 97 <= marker <= 122:  # a-z -> 27..52
            declared = marker - 97 + 27
        else:
            raise PatchCorruptError(
                f"Invalid base85 length marker {marker!r} on line {self.lines}"
            )
        payload = line[1:]
        expected_payload = ((declared + 3) // 4) * 5
        if len(payload) != expected_payload:
            raise PatchCorruptError(
                "Base85 line length mismatch: "
                f"marker declares {declared} decoded bytes but payload has "
                f"{len(payload)} chars (expected {expected_payload})"
            )
        try:
            raw = base64.b85decode(payload)
        except (ValueError, binascii.Error) as exc:
            raise PatchCorruptError(f"Invalid base85 data on line {self.lines}: {exc}") from exc
        if len(raw) < declared:
            raise PatchCorruptError(f"Base85 line {self.lines} decoded too few bytes")
        self._compressed.extend(raw[:declared])
        if len(self._compressed) >= CHUNK:
            self._pump()

    def _pump(self) -> None:
        if not self._compressed:
            return
        try:
            out = self._z.decompress(bytes(self._compressed))
        except zlib.error as exc:
            raise PatchCorruptError(f"Corrupt zlib stream in binary patch: {exc}") from exc
        self._compressed.clear()
        if self._z.unused_data:
            raise PatchCorruptError("Trailing bytes after zlib stream in binary fragment")
        if out:
            self.decoded_length += len(out)
            self.consumer.write(out)  # type: ignore[attr-defined]

    def finish(self) -> None:
        self._pump()
        try:
            tail = self._z.flush()
        except zlib.error as exc:
            raise PatchCorruptError(f"Truncated or invalid zlib stream: {exc}") from exc
        if tail:
            self.decoded_length += len(tail)
            self.consumer.write(tail)  # type: ignore[attr-defined]
        if self._z.unused_data:
            raise PatchCorruptError("Trailing bytes after zlib stream in binary fragment")
        if not self._z.eof:
            raise PatchCorruptError(
                "Compressed binary data is truncated (zlib stream has no end)"
            )
        if self.decoded_length != self.expected_length:
            raise PatchCorruptError(
                f"Decoded fragment length {self.decoded_length} does not match "
                f"header length {self.expected_length}"
            )


class _LineReader:
    """Sequential line reader with one-line lookahead support."""

    def __init__(self, stream: BinaryIO) -> None:
        self._readline = stream.readline
        self._pending: bytes | None = None

    def readline(self) -> bytes:
        if self._pending is not None:
            line = self._pending
            self._pending = None
            return line
        return self._readline()

    def push_back(self, line: bytes) -> None:
        if self._pending is not None:
            raise RuntimeError("only one line of lookahead may be pushed back")
        self._pending = line


def _read_block_data(reader: _LineReader, decoder: _BlockDecoder) -> bytes | None:
    """Read base85 lines of one fragment.

    Returns ``None`` at EOF, ``b""`` when the blank terminator was consumed,
    or the already-read non-data lookahead line (next fragment header /
    ``diff --git``).
    """
    while True:
        line = reader.readline()
        if line == b"":
            return None
        body = _line_body(line)
        if body == b"":
            return b""
        if body.startswith(b"literal ") or body.startswith(b"delta ") or body.startswith(
            b"diff --git "
        ):
            return line
        decoder.feed_b85_line(body)


# ---------------------------------------------------------------------------
# Object staging and bounded random-access sources
# ---------------------------------------------------------------------------


@dataclass
class BlobRecord:
    sha: str
    size: int
    spool: Path
    object_path: Path


class StagingArea:
    """Temporary object store inside the repository directory.

    New loose objects are written under ``root/objects`` with the normal
    ``xx/yyyy...`` layout.  Nothing is published into the real
    ``objects/`` directory until :meth:`publish` is called.
    """

    def __init__(self, repo_dir: Path, objects_dir: Path) -> None:
        self.repo_dir = repo_dir
        self.objects_dir = objects_dir
        self.root = Path(
            tempfile.mkdtemp(prefix=".gbp-stage-", dir=str(repo_dir))
        )
        self.obj_root = self.root / "objects"
        self.spool_root = self.root / "spool"
        self.obj_root.mkdir()
        self.spool_root.mkdir()
        self._published: list[Path] = []

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def write_object_bytes(self, type_name: bytes, payload: bytes) -> str:
        sha = hashlib.sha1(
            type_name + b" " + str(len(payload)).encode("ascii") + b"\0" + payload
        ).hexdigest()
        self._write_loose(sha, zlib.compress(type_name + b" " + str(len(payload)).encode() + b"\0" + payload))
        return sha

    def write_loose_file(
        self, type_name: bytes, size: int, content_path: Path, sha: str
    ) -> Path:
        """Compress ``type <size>\\0`` + plaintext file into a loose object."""
        final_dir = self.obj_root / sha[:2]
        final_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.obj_root / f".tmp-{uuid.uuid4().hex}"
        compressor = zlib.compressobj(6, zlib.DEFLATED, zlib.MAX_WBITS)
        try:
            with open(tmp, "wb") as out, open(content_path, "rb") as inp:
                header = type_name + b" " + str(size).encode("ascii") + b"\0"
                out.write(compressor.compress(header))
                while True:
                    chunk = inp.read(CHUNK)
                    if not chunk:
                        break
                    out.write(compressor.compress(chunk))
                out.write(compressor.flush())
            os.replace(tmp, self.obj_root / sha[:2] / sha[2:])
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        return self.obj_root / sha[:2] / sha[2:]

    def _write_loose(self, sha: str, compressed: bytes) -> Path:
        final_dir = self.obj_root / sha[:2]
        final_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.obj_root / f".tmp-{uuid.uuid4().hex}"
        with open(tmp, "wb") as f:
            f.write(compressed)
        os.replace(tmp, final_dir / sha[2:])
        return final_dir / sha[2:]

    def publish(self) -> int:
        """Hard-link every staged object into the real object store.

        Existing destination objects are left untouched (they are
        content-addressed, so same path means same content).  Newly created
        links are rolled back if publication fails.
        """
        count = 0
        try:
            for src in sorted(self.obj_root.rglob("*")):
                if not src.is_file():
                    continue
                if len(src.parent.name) != 2 or not re.fullmatch(r"[0-9a-f]{38}", src.name):
                    continue
                dest_dir = self.objects_dir / src.parent.name
                dest = dest_dir / src.name
                dest_dir.mkdir(parents=True, exist_ok=True)
                try:
                    os.link(src, dest)
                    self._published.append(dest)
                    count += 1
                except FileExistsError:
                    # Object already present in the real store.
                    continue
        except BaseException:
            for dest in self._published:
                try:
                    dest.unlink()
                except OSError:
                    pass
            self._published.clear()
            raise
        return count


class PlainFileSource:
    """Random-access source over a plaintext spool file."""

    def __init__(self, path: Path, size: int, data_offset: int = 0) -> None:
        self._fh = open(path, "rb", buffering=CHUNK)
        self.size = size
        self.data_offset = data_offset

    def read_at(self, offset: int, length: int) -> bytes:
        if length == 0:
            return b""
        self._fh.seek(self.data_offset + offset)
        chunks: list[bytes] = []
        remaining = length
        while remaining > 0:
            chunk = self._fh.read(remaining)
            if not chunk:
                raise PatchCorruptError(
                    f"Delta source read past end at offset {offset} "
                    f"(wanted {length}, source size {self.size})"
                )
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def close(self) -> None:
        self._fh.close()


class EmptySource:
    """Source for a delta applied to a non-existent (empty) file."""

    size = 0

    def read_at(self, offset: int, length: int) -> bytes:
        raise PatchCorruptError(
            f"Delta copy reads {length} bytes at offset {offset} from an empty original"
        )

    def close(self) -> None:
        pass


class StoreBlobSource:
    """Random-access source for a base blob in the real object store.

    Small blobs are served from the bytes Dulwich already loaded.  Large loose
    blobs are stream-inflated into a staging spool and served by seek.  Packed
    blobs go through Dulwich's ``get_raw`` (the delta workloads in scope are
    small files).
    """

    def __init__(
        self,
        store: object,
        sha_hex: str,
        stage: StagingArea,
        max_inmemory: int = DEFAULT_MAX_INMEMORY_SOURCE,
    ) -> None:
        self.sha = sha_hex
        self._data: bytes | None = None
        self._file_source: PlainFileSource | None = None

        objects_path = Path(getattr(store, "path", "")) if getattr(store, "path", None) else None
        loose_path = None
        if objects_path is not None:
            candidate = objects_path / sha_hex[:2] / sha_hex[2:]
            if candidate.is_file():
                loose_path = candidate

        if loose_path is not None:
            spool = stage.spool_root / f"base-{sha_hex}.spool"
            decompressor = zlib.decompressobj()
            with open(loose_path, "rb") as src, open(spool, "wb") as out:
                while True:
                    chunk = src.read(CHUNK)
                    if not chunk:
                        break
                    out.write(decompressor.decompress(chunk))
                out.write(decompressor.flush())
            # The spool is the canonical loose content: b"blob <size>\0<data>".
            with open(spool, "rb") as fh:
                header = b""
                while b"\0" not in header:
                    byte = fh.read(1)
                    if not byte:
                        raise PatchCorruptError(
                            f"Loose base object {sha_hex} has no valid header"
                        )
                    header += byte
                try:
                    type_name, size_text = header[:-1].split(b" ", 1)
                    size = int(size_text)
                except (ValueError, IndexError) as exc:
                    raise PatchCorruptError(f"Invalid loose object header for {sha_hex}") from exc
                if type_name != b"blob":
                    raise BaseTreeMismatch(
                        f"Base path object {sha_hex} is {type_name.decode()}, not a blob"
                    )
                data_offset = fh.tell()
            self._file_source = PlainFileSource(spool, size, data_offset)
            self.size = size
            return

        obj = store[sha_hex.encode("ascii")]  # type: ignore[index]
        if not isinstance(obj, Blob):
            raise BaseTreeMismatch(
                f"Base object {sha_hex} is not a blob (got {type(obj).__name__})"
            )
        self._data = obj.data
        self.size = len(self._data)
        if self.size > max_inmemory:
            # Fallback for a large packed blob: spool the bytes Dulwich gave us.
            spool = stage.spool_root / f"base-{sha_hex}.bin"
            with open(spool, "wb") as out:
                out.write(self._data)
            self._file_source = PlainFileSource(spool, self.size)
            self._data = None

    def read_at(self, offset: int, length: int) -> bytes:
        if length == 0:
            return b""
        if self._file_source is not None:
            return self._file_source.read_at(offset, length)
        assert self._data is not None
        if offset < 0 or offset + length > len(self._data):
            raise PatchCorruptError(
                "Delta copy range outside original file: "
                f"offset={offset} length={length} size={len(self._data)}"
            )
        return self._data[offset : offset + length]

    def close(self) -> None:
        if self._file_source is not None:
            self._file_source.close()


# ---------------------------------------------------------------------------
# Git binary delta application
# ---------------------------------------------------------------------------


def _read_delta_byte(fh: BinaryIO) -> int:
    byte = fh.read(1)
    if not byte:
        raise PatchCorruptError("Truncated binary delta instruction stream")
    return byte[0]


def _read_delta_varint(fh: BinaryIO) -> int:
    value = 0
    shift = 0
    while True:
        byte = _read_delta_byte(fh)
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value
        shift += 7
        if shift > 63:
            raise PatchCorruptError("Binary delta varint is too long")


def apply_delta_file(
    delta_path: Path, source: object, sink: object
) -> None:
    """Apply a Git binary delta instruction file to ``source``.

    ``source`` must provide ``size`` and ``read_at(offset, length)``.  The
    result is written through ``sink.write(bytes)``.  Every copy range is
    bounds-checked against the original file size.
    """
    with open(delta_path, "rb", buffering=CHUNK) as fh:
        source_size = _read_delta_varint(fh)
        target_size = _read_delta_varint(fh)
        if source_size != source.size:
            raise PatchCorruptError(
                f"Delta header source size {source_size} does not match original "
                f"file size {source.size}"
            )
        announce = getattr(sink, "set_declared_size", None)
        if callable(announce):
            announce(target_size)
        output_length = 0
        while True:
            opcode_byte = fh.read(1)
            if not opcode_byte:
                break
            opcode = opcode_byte[0]
            if opcode & 0x80:
                offset = 0
                length = 0
                if opcode & 0x01:
                    offset |= _read_delta_byte(fh)
                if opcode & 0x02:
                    offset |= _read_delta_byte(fh) << 8
                if opcode & 0x04:
                    offset |= _read_delta_byte(fh) << 16
                if opcode & 0x08:
                    offset |= _read_delta_byte(fh) << 24
                if opcode & 0x10:
                    length |= _read_delta_byte(fh)
                if opcode & 0x20:
                    length |= _read_delta_byte(fh) << 8
                if opcode & 0x40:
                    length |= _read_delta_byte(fh) << 16
                if length == 0:
                    length = 0x10000  # Git convention
                if offset > source.size or length > source.size - offset:
                    raise PatchCorruptError(
                        "Delta copy references bytes outside the original file: "
                        f"offset={offset} length={length} source_size={source.size}"
                    )
                copied = 0
                while copied < length:
                    want = min(CHUNK, length - copied)
                    chunk = source.read_at(offset + copied, want)
                    sink.write(chunk)  # type: ignore[attr-defined]
                    output_length += len(chunk)
                    copied += len(chunk)
            else:
                literal_length = opcode
                if literal_length:
                    data = fh.read(literal_length)
                    if len(data) != literal_length:
                        raise PatchCorruptError("Truncated literal in binary delta")
                    sink.write(data)  # type: ignore[attr-defined]
                    output_length += literal_length
        if output_length != target_size:
            raise PatchCorruptError(
                f"Delta produced {output_length} bytes but target header declares {target_size}"
            )


class BlobSink:
    """Streams result plaintext to a spool file and stages the loose blob."""

    def __init__(self, stage: StagingArea, expected_size: int | None = None) -> None:
        self.stage = stage
        self.spool = stage.spool_root / f"out-{uuid.uuid4().hex}.bin"
        self._fh = open(self.spool, "wb", buffering=CHUNK)
        self.size = 0
        self._hasher = hashlib.sha1()
        self._declared_size = expected_size
        if expected_size is not None:
            self._hasher.update(b"blob " + str(expected_size).encode("ascii") + b"\0")

    def set_declared_size(self, size: int) -> None:
        if self._declared_size is None:
            self._declared_size = size
            self._hasher = hashlib.sha1()
            self._hasher.update(b"blob " + str(size).encode("ascii") + b"\0")

    def write(self, data: bytes) -> None:
        if data:
            self._fh.write(data)
            self.size += len(data)
            self._hasher.update(data)

    def finish(self) -> BlobRecord:
        self._fh.flush()
        self._fh.close()
        if self._declared_size is not None and self.size != self._declared_size:
            raise PatchCorruptError(
                f"Result blob length {self.size} does not match declared {self._declared_size}"
            )
        sha = self._hasher.hexdigest()
        object_path = self.stage.write_loose_file(b"blob", self.size, self.spool, sha)
        return BlobRecord(sha=sha, size=self.size, spool=self.spool, object_path=object_path)

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.close()


# ---------------------------------------------------------------------------
# Patch section metadata
# ---------------------------------------------------------------------------


@dataclass
class _Section:
    diff_line: bytes = b""
    diff_old: bytes | None = None
    diff_new: bytes | None = None
    old_file: bytes | None = None
    new_file: bytes | None = None
    old_devnull: bool = False
    new_devnull: bool = False
    old_mode: int | None = None
    new_mode: int | None = None
    idx_mode: int | None = None
    old_id: str | None = None
    new_id: str | None = None
    add_header: bool = False
    delete_header: bool = False
    rename_from: bytes | None = None
    rename_to: bytes | None = None
    copy_from: bytes | None = None
    copy_to: bytes | None = None

    # resolved during preparation
    op: str = "modify"  # add | modify | delete | rename | mode
    src_path: bytes | None = None
    dst_path: bytes | None = None
    effective_mode: int = 0o100644


@dataclass
class _BaseEntry:
    mode: int
    sha: str


@dataclass
class _Change:
    mode: int
    sha: str


# ---------------------------------------------------------------------------
# Main applier
# ---------------------------------------------------------------------------


class _PatchApplier:
    def __init__(
        self,
        repo: object,
        base_tree: str,
        *,
        max_inmemory_source: int = DEFAULT_MAX_INMEMORY_SOURCE,
    ) -> None:
        self.max_inmemory_source = max_inmemory_source
        self.repo_obj = repo
        self.store, self.repo_dir, self.objects_dir = self._open_repo(repo)
        self.base_tree = _normalize_hex_id(base_tree)
        self.stage = StagingArea(self.repo_dir, self.objects_dir)
        self.changes: dict[bytes, _Change | None] = {}
        self.change_order: list[PatchChange] = []
        self.tree_cache: dict[bytes, Tree] = {}
        self.objects_written = 0
        self._sinks: list[BlobSink] = []

    def _make_sink(self, expected_size: int | None = None) -> BlobSink:
        sink = BlobSink(self.stage, expected_size=expected_size)
        self._sinks.append(sink)
        return sink

    # -- repository ---------------------------------------------------------

    @staticmethod
    def _open_repo(repo: object) -> tuple[object, Path, Path]:
        from .object_store import BaseObjectStore
        from .repo import Repo

        if isinstance(repo, Repo):
            store = repo.object_store
            repo_dir = Path(os.fspath(repo.path))
        elif isinstance(repo, BaseObjectStore):
            store = repo
            objects_dir = Path(os.fspath(store.path))  # type: ignore[attr-defined]
            return store, objects_dir.parent, objects_dir
        else:
            opened = Repo(os.fspath(repo))  # type: ignore[arg-type]
            store = opened.object_store
            repo_dir = Path(os.fspath(opened.path))
        objects_dir = Path(os.fspath(getattr(store, "path", repo_dir / "objects")))
        if not objects_dir.is_dir():
            raise BinaryPatchError(f"Git object directory not found: {objects_dir}")
        return store, repo_dir, objects_dir

    def close(self) -> None:
        for sink in self._sinks:
            try:
                sink.close()
            except OSError:
                pass
        self._sinks.clear()
        self.stage.cleanup()

    # -- base tree navigation ----------------------------------------------

    def _load_base_tree(self, sha_hex: str) -> Tree:
        try:
            obj = self.store[sha_hex.encode("ascii")]  # type: ignore[index]
        except KeyError as exc:
            raise BaseTreeMismatch(
                f"Specified base tree {sha_hex} is not present in the object store"
            ) from exc
        if isinstance(obj, Commit):
            tree_sha = obj.tree
            sha_hex = _id_to_hex(tree_sha)
            try:
                obj = self.store[sha_hex.encode("ascii")]  # type: ignore[index]
            except KeyError as exc:
                raise BaseTreeMismatch(
                    f"Commit {self.base_tree} points to missing tree {sha_hex}"
                ) from exc
        if not isinstance(obj, Tree):
            raise BaseTreeMismatch(
                f"Specified base id {self.base_tree} is not a tree (got {type(obj).__name__})"
            )
        self.tree_cache[b""] = obj
        return obj

    def _lookup_base(self, path: bytes) -> _BaseEntry | None:
        """Return the base entry at ``path`` or None if any component is absent."""
        root = self.tree_cache.get(b"") or self._load_base_tree(self.base_tree)
        parts = path.split(b"/")
        tree = root
        current = b""
        for index, part in enumerate(parts):
            current = part if not current else current + b"/" + part
            if part not in tree:
                return None
            mode, sha = tree[part]
            if index == len(parts) - 1:
                return _BaseEntry(mode=int(mode), sha=_id_to_hex(sha))
            if not stat.S_ISDIR(int(mode)):
                raise BaseTreeMismatch(
                    f"Base path {path.decode('utf-8', 'replace')} crosses a non-directory "
                    f"entry {current.decode('utf-8', 'replace')}"
                )
            cached = self.tree_cache.get(current)
            if cached is None:
                child = self.store[_id_to_hex(sha).encode("ascii")]  # type: ignore[index]
                if not isinstance(child, Tree):
                    raise BaseTreeMismatch(
                        f"Base tree entry {current.decode('utf-8', 'replace')} is not a tree"
                    )
                self.tree_cache[current] = child
                cached = child
            tree = cached
        return None  # pragma: no cover - empty path

    # -- section preparation / base matching --------------------------------

    def _resolve_paths(self, sec: _Section) -> None:
        if sec.rename_from is not None:
            sec.src_path = _validate_repo_path(sec.rename_from)
            dst = sec.rename_to or sec.new_file or sec.diff_new
            if dst is None:
                raise PatchCorruptError("Rename section without destination path")
            if dst.startswith(b"a/") or dst.startswith(b"b/") or b"/" not in dst:
                # rename headers are unprefixed repo paths; diff header is prefixed.
                if dst in (sec.diff_new,):
                    dst = _strip_one_prefix(dst)
            sec.dst_path = _validate_repo_path(dst)
            sec.op = "rename"
            return
        if sec.copy_from is not None:
            sec.src_path = _validate_repo_path(sec.copy_from)
            dst = sec.copy_to or sec.new_file or sec.diff_new
            if dst is None:
                raise PatchCorruptError("Copy section without destination path")
            if dst == sec.diff_new and b"/" in dst:
                dst = _strip_one_prefix(dst)
            sec.dst_path = _validate_repo_path(dst)
            sec.op = "modify"
            return

        old_raw = sec.old_file if sec.old_file is not None else sec.diff_old
        new_raw = sec.new_file if sec.new_file is not None else sec.diff_new
        if sec.old_devnull or sec.add_header or _is_zero_hex(sec.old_id):
            sec.src_path = None
        elif old_raw is not None:
            sec.src_path = _validate_repo_path(_strip_one_prefix(old_raw))
        if sec.new_devnull or sec.delete_header or _is_zero_hex(sec.new_id):
            sec.dst_path = None
        elif new_raw is not None:
            sec.dst_path = _validate_repo_path(_strip_one_prefix(new_raw))

        if sec.dst_path is None and sec.src_path is not None:
            sec.op = "delete"
        elif sec.src_path is None and sec.dst_path is not None:
            sec.op = "add"
        elif sec.src_path == sec.dst_path:
            sec.op = "modify"
        else:
            # Different paths without explicit rename headers: treat as rename.
            sec.op = "rename"

    def _prepare(self, sec: _Section) -> _BaseEntry | None:
        self._resolve_paths(sec)
        path_for_base = sec.dst_path if sec.op == "add" else sec.src_path
        if path_for_base is None:
            raise PatchCorruptError("Could not determine file path for patch section")

        base_entry = self._lookup_base(path_for_base)

        if sec.op == "add":
            if base_entry is not None:
                raise BaseTreeMismatch(
                    f"Patch adds {path_for_base.decode('utf-8', 'replace')} but the base "
                    f"tree already contains blob {base_entry.sha}",
                    path=path_for_base,
                    expected=None,
                    actual=base_entry.sha,
                )
            sec.effective_mode = sec.new_mode or sec.idx_mode or 0o100644
            return None

        if base_entry is None:
            raise BaseTreeMismatch(
                f"Path {path_for_base.decode('utf-8', 'replace')} is not present in base "
                f"tree {self.base_tree}; the patch was generated from a different tree",
                path=path_for_base,
            )

        if sec.old_id and not _is_zero_hex(sec.old_id):
            if not _id_matches(sec.old_id, base_entry.sha):
                raise BaseTreeMismatch(
                    f"Pre-image blob id {sec.old_id} in patch for "
                    f"{path_for_base.decode('utf-8', 'replace')} does not match base tree "
                    f"entry {base_entry.sha}",
                    path=path_for_base,
                    expected=base_entry.sha,
                    actual=sec.old_id,
                )
        if sec.old_mode is not None and sec.old_mode != base_entry.mode:
            raise BaseTreeMismatch(
                f"Pre-image mode {sec.old_mode:06o} in patch for "
                f"{path_for_base.decode('utf-8', 'replace')} does not match base tree "
                f"mode {base_entry.mode:06o}",
                path=path_for_base,
                expected=f"{base_entry.mode:06o}",
                actual=f"{sec.old_mode:06o}",
            )

        if sec.op == "delete":
            sec.effective_mode = 0
        else:
            sec.effective_mode = (
                sec.new_mode or sec.idx_mode or base_entry.mode or 0o100644
            )
        return base_entry

    # -- change recording ---------------------------------------------------

    def _record_result(self, sec: _Section, record: BlobRecord) -> None:
        assert sec.dst_path is not None
        mode = _regular_mode(sec.effective_mode)
        self.changes[sec.dst_path] = _Change(mode=mode, sha=record.sha)
        self.change_order.append(PatchChange(path=sec.dst_path, mode=mode, sha=record.sha))
        if sec.op == "rename" and sec.src_path is not None and sec.src_path != sec.dst_path:
            self.changes[sec.src_path] = None
            self.change_order.append(PatchChange(path=sec.src_path, mode=None, sha=None))

    def _record_deletion(self, sec: _Section) -> None:
        assert sec.src_path is not None
        self.changes[sec.src_path] = None
        self.change_order.append(PatchChange(path=sec.src_path, mode=None, sha=None))
        if sec.op == "rename" and sec.dst_path is not None:
            # Rename-to with empty content? Not expected; keep destination absent.
            self.changes[sec.dst_path] = None

    def _record_header_only(self, sec: _Section, base_entry: _BaseEntry | None) -> None:
        """Mode-only change or pure rename/copy with no content fragment."""
        self._resolve_paths(sec)
        if sec.op == "delete":
            self._record_deletion(sec)
            return
        if sec.op == "add":
            # A header-only add without data cannot produce content.
            raise PatchCorruptError(
                f"New file {sec.dst_path!r} has no binary or text content"
            )
        if base_entry is None:
            raise BaseTreeMismatch(
                f"Path {sec.src_path!r} is not present in base tree {self.base_tree}"
            )
        mode = _regular_mode(sec.new_mode or sec.idx_mode or base_entry.mode)
        dst = sec.dst_path or sec.src_path
        assert dst is not None
        self.changes[dst] = _Change(mode=mode, sha=base_entry.sha)
        self.change_order.append(PatchChange(path=dst, mode=mode, sha=base_entry.sha))
        if sec.op == "rename" and sec.src_path is not None and sec.src_path != dst:
            self.changes[sec.src_path] = None
            self.change_order.append(PatchChange(path=sec.src_path, mode=None, sha=None))

    # -- stream processing --------------------------------------------------

    def run(self, stream: BinaryIO) -> None:
        reader = _LineReader(stream)
        line = reader.readline()
        while line:
            if line.startswith(b"diff --git "):
                line = self._process_section(reader, line)
            else:
                # Tolerate leading preamble / blank lines before the first diff.
                line = reader.readline()

    def _process_section(self, reader: _LineReader, diff_line: bytes) -> bytes:
        sec = _Section(diff_line=_line_body(diff_line))
        sec.diff_old, sec.diff_new = _parse_diff_header_paths(sec.diff_line)

        while True:
            line = reader.readline()
            if line == b"":
                self._finalize_header_phase(sec, reader, eof=True)
                return b""
            body = _line_body(line)

            if body.startswith(b"new file mode "):
                sec.new_mode = _parse_octal_mode(body.split()[-1])
                sec.add_header = True
            elif body.startswith(b"deleted file mode "):
                sec.old_mode = _parse_octal_mode(body.split()[-1])
                sec.delete_header = True
            elif body.startswith(b"old mode "):
                sec.old_mode = _parse_octal_mode(body.split()[-1])
            elif body.startswith(b"new mode "):
                sec.new_mode = _parse_octal_mode(body.split()[-1])
            elif body.startswith(b"rename from "):
                sec.rename_from = _unquote_name(body[len(b"rename from ") :].strip())
            elif body.startswith(b"rename to "):
                sec.rename_to = _unquote_name(body[len(b"rename to ") :].strip())
            elif body.startswith(b"copy from "):
                sec.copy_from = _unquote_name(body[len(b"copy from ") :].strip())
            elif body.startswith(b"copy to "):
                sec.copy_to = _unquote_name(body[len(b"copy to ") :].strip())
            elif body.startswith(b"similarity index ") or body.startswith(
                b"dissimilarity index "
            ):
                pass
            elif body.startswith(b"index "):
                self._parse_index_line(sec, body)
            elif body.startswith(b"--- "):
                path = _parse_file_line_path(body[4:])
                if path == b"/dev/null":
                    sec.old_devnull = True
                else:
                    sec.old_file = path
            elif body.startswith(b"+++ "):
                path = _parse_file_line_path(body[4:])
                if path == b"/dev/null":
                    sec.new_devnull = True
                else:
                    sec.new_file = path
            elif body == b"GIT binary patch":
                return self._process_binary(reader, sec)
            elif body.startswith(b"@@"):
                return self._process_text(reader, sec, body)
            elif body.startswith(b"Binary files "):
                raise PatchUnsupportedError(
                    "Patch contains 'Binary files ... differ' without a GIT binary "
                    "patch section (regenerate with git diff --binary)"
                )
            elif body.startswith(b"diff --git "):
                self._finalize_header_phase(sec, reader, eof=False, lookahead=line)
                return line
            elif body == b"":
                continue
            else:
                # Unknown extension: treat the section headers as complete and
                # leave the line for the next section / hunk parser.
                self._finalize_header_phase(sec, reader, eof=False, lookahead=line)
                return line

    def _finalize_header_phase(
        self, sec: _Section, reader: _LineReader, *, eof: bool, lookahead: bytes | None = None
    ) -> None:
        """Handle a section that never reached a body (mode-only / rename)."""
        base_entry = None
        try:
            base_entry = self._prepare(sec)
        except BaseTreeMismatch:
            raise
        # A section with an index/content expectation but no body is only a
        # mode/rename-only change when it carries mode or rename metadata.
        if sec.new_mode is not None or sec.old_mode is not None or sec.rename_from is not None:
            self._record_header_only(sec, base_entry)
        elif sec.op == "delete":
            self._record_deletion(sec)
        elif sec.op == "add":
            raise PatchCorruptError(f"New file section {sec.diff_line!r} has no content")
        # Otherwise it is a no-op metadata section.

    def _parse_index_line(self, sec: _Section, body: bytes) -> None:
        parts = body.split()
        # parts: [b"index", b"old..new"] or [..., b"mode"]
        if len(parts) < 2:
            raise PatchCorruptError(f"Malformed index line: {body!r}")
        pair = parts[1]
        if b".." not in pair:
            raise PatchCorruptError(f"Malformed index id pair: {pair!r}")
        old, new = pair.split(b"..", 1)
        sec.old_id = old.decode("ascii", "replace")
        sec.new_id = new.decode("ascii", "replace")
        if len(parts) >= 3:
            try:
                sec.idx_mode = int(parts[2], 8)
            except ValueError as exc:
                raise PatchCorruptError(f"Invalid mode in index line: {body!r}") from exc

    # -- binary sections ----------------------------------------------------

    def _process_binary(self, reader: _LineReader, sec: _Section) -> bytes:
        base_entry = self._prepare(sec)
        block_no = 0
        pending: bytes | None = None
        self._forward_source: PlainFileSource | EmptySource | None = None
        try:
            while True:
                hline = pending if pending is not None else reader.readline()
                pending = None
                if hline == b"":
                    if block_no == 0:
                        raise PatchCorruptError(
                            f"{sec.diff_line.decode('utf-8', 'replace')}: "
                            "GIT binary patch without fragment header"
                        )
                    return b""
                header = _line_body(hline)
                if header == b"":
                    continue
                if header.startswith(b"diff --git "):
                    return hline
                if not (header.startswith(b"literal ") or header.startswith(b"delta ")):
                    raise PatchCorruptError(
                        f"Expected 'literal N' or 'delta N', got {header[:60]!r}"
                    )
                if block_no >= 2:
                    raise PatchCorruptError(
                        "A file section may contain at most two binary fragments"
                    )
                is_delta = header.startswith(b"delta ")
                try:
                    expected = int(header.split()[1])
                except (IndexError, ValueError) as exc:
                    raise PatchCorruptError(f"Invalid binary fragment header: {header!r}") from exc
                if expected < 0:
                    raise PatchCorruptError(f"Negative fragment length in {header!r}")

                lookahead = self._process_one_block(
                    reader, sec, base_entry, block_no, is_delta, expected
                )
                block_no += 1
                if lookahead is None:
                    return b""
                if lookahead != b"":
                    pending = lookahead
        finally:
            if self._forward_source is not None:
                self._forward_source.close()
                self._forward_source = None

    def _process_one_block(
        self,
        reader: _LineReader,
        sec: _Section,
        base_entry: _BaseEntry | None,
        block_no: int,
        is_delta: bool,
        expected: int,
    ) -> bytes | None:
        """Decode and apply/validate one fragment.

        Returns the block lookahead line protocol from
        :func:`_read_block_data` (``None`` EOF, ``b""`` blank terminator, or
        the next header line).  For the forward block it also stashes the
        result source on ``self._forward_source`` for the reverse block.
        """
        if block_no == 0:
            return self._apply_forward_block(reader, sec, base_entry, is_delta, expected)
        return self._validate_reverse_block(
            reader, sec, base_entry, is_delta, expected
        )

    def _apply_forward_block(
        self,
        reader: _LineReader,
        sec: _Section,
        base_entry: _BaseEntry | None,
        is_delta: bool,
        expected: int,
    ) -> bytes | None:
        if sec.op == "delete":
            # Forward image of a deletion is empty (Git emits "literal 0").
            counter = _GitBlobHasher()
            counter.set_declared_size(0)
            decoder = _BlockDecoder(expected, counter)
            lookahead = _read_block_data(reader, decoder)
            decoder.finish()
            if counter.size != 0:
                raise PatchCorruptError("Deletion forward fragment must be empty")
            self._record_deletion(sec)
            self._forward_source = EmptySource()
            return lookahead

        if sec.op == "add":
            source: object = EmptySource() if is_delta else None
            sink = self._make_sink(None if is_delta else expected)
            if is_delta:
                lookahead = self._decode_delta_block(reader, expected, source, sink)
            else:
                decoder = _BlockDecoder(expected, sink)
                lookahead = _read_block_data(reader, decoder)
                decoder.finish()
            record = sink.finish()
            self._record_result(sec, record)
            self._forward_source = PlainFileSource(record.spool, record.size)
            return lookahead

        # modify / rename with existing base
        assert base_entry is not None
        source = StoreBlobSource(
            self.store, base_entry.sha, self.stage, self.max_inmemory_source
        )
        try:
            sink = self._make_sink(None if is_delta else expected)
            if is_delta:
                lookahead = self._decode_delta_block(reader, expected, source, sink)
            else:
                decoder = _BlockDecoder(expected, sink)
                lookahead = _read_block_data(reader, decoder)
                decoder.finish()
            record = sink.finish()
        finally:
            source.close()
        self._record_result(sec, record)
        self._forward_source = PlainFileSource(record.spool, record.size)
        return lookahead

    def _decode_delta_block(
        self,
        reader: _LineReader,
        expected: int,
        source: object,
        sink: BlobSink,
    ) -> bytes | None:
        """Decode a delta fragment's zlib payload to a spool, then apply it."""
        delta_path = self.stage.spool_root / f"delta-{uuid.uuid4().hex}.bin"
        with open(delta_path, "wb", buffering=CHUNK) as delta_fh:
            consumer = _FileConsumer(delta_fh)
            decoder = _BlockDecoder(expected, consumer)
            lookahead = _read_block_data(reader, decoder)
            decoder.finish()
        apply_delta_file(delta_path, source, sink)
        try:
            delta_path.unlink()
        except OSError:
            pass
        return lookahead

    def _validate_reverse_block(
        self,
        reader: _LineReader,
        sec: _Section,
        base_entry: _BaseEntry | None,
        is_delta: bool,
        expected: int,
    ) -> bytes | None:
        # The reverse fragment reconstructs the pre-image: the base blob for
        # modify/delete, or the canonical empty blob for an addition.
        if sec.op == "add":
            expected_old_sha = EMPTY_BLOB_SHA
        elif base_entry is not None:
            expected_old_sha = base_entry.sha
        else:
            raise BaseTreeMismatch(
                f"Section {sec.diff_line.decode('utf-8', 'replace')} has no base entry"
            )

        if not is_delta:
            hasher = _GitBlobHasher()
            hasher.set_declared_size(expected)
            decoder = _BlockDecoder(expected, hasher)
            lookahead = _read_block_data(reader, decoder)
            decoder.finish()
            sha = hasher.hexdigest()
            if sha != expected_old_sha:
                raise PatchCorruptError(
                    f"Reverse literal fragment for {sec.diff_line.decode('utf-8', 'replace')} "
                    f"reconstructs blob {sha}, expected base blob {expected_old_sha}"
                )
            if base_entry is not None and hasher.size != _blob_size(self.store, base_entry.sha):
                raise PatchCorruptError("Reverse literal length disagrees with base blob")
            return lookahead

        # Reverse delta: its source is the forward result (new image).
        forward_source = getattr(self, "_forward_source", None)
        if forward_source is None:
            forward_source = EmptySource()
        delta_path = self.stage.spool_root / f"reverse-delta-{uuid.uuid4().hex}.bin"
        hasher = _GitBlobHasher()
        with open(delta_path, "wb", buffering=CHUNK) as delta_fh:
            consumer = _FileConsumer(delta_fh)
            decoder = _BlockDecoder(expected, consumer)
            lookahead = _read_block_data(reader, decoder)
            decoder.finish()
        try:
            apply_delta_file(delta_path, forward_source, hasher)
        finally:
            try:
                delta_path.unlink()
            except OSError:
                pass
        sha = hasher.hexdigest()
        if sha != expected_old_sha:
            raise PatchCorruptError(
                f"Reverse delta for {sec.diff_line.decode('utf-8', 'replace')} does not "
                f"reconstruct base blob {expected_old_sha} (got {sha})"
            )
        return lookahead

    # -- text unified-diff sections ----------------------------------------

    def _process_text(self, reader: _LineReader, sec: _Section, first_body: bytes) -> bytes:
        base_entry = self._prepare(sec)
        hunks: list[PatchHunk] = []
        body = first_body
        lookahead: bytes | None = None
        while True:
            match = _HUNK_RE.match(body)
            if not match:
                raise PatchCorruptError(f"Malformed hunk header: {body[:80]!r}")
            old_start = int(match.group(1))
            old_count = int(match.group(2)) if match.group(2) else 1
            new_start = int(match.group(3))
            new_count = int(match.group(4)) if match.group(4) else 1
            hunk_lines: list[bytes] = []
            while True:
                line = reader.readline()
                if line == b"":
                    lookahead = None
                    break
                candidate = _line_body(line)
                if candidate[:1] in (b" ", b"+", b"-", b"\\"):
                    hunk_lines.append(candidate)
                else:
                    lookahead = line
                    break
            hunks.append(
                PatchHunk(
                    old_start=old_start,
                    old_count=old_count,
                    new_start=new_start,
                    new_count=new_count,
                    lines=hunk_lines,
                )
            )
            if lookahead is None:
                break
            body = _line_body(lookahead)
            if body == b"":
                # Blank separator: read the next real line.
                line = reader.readline()
                if line == b"":
                    lookahead = None
                    break
                lookahead = line
                body = _line_body(line)
            if body.startswith(b"@@"):
                continue
            break

        if sec.op == "delete":
            self._record_deletion(sec)
            return lookahead if lookahead is not None else b""

        if sec.op == "add":
            original_lines: list[bytes] = []
        else:
            assert base_entry is not None
            obj = self.store[base_entry.sha.encode("ascii")]  # type: ignore[index]
            if not isinstance(obj, Blob):
                raise BaseTreeMismatch(f"Base object {base_entry.sha} is not a blob")
            original_lines = _split_nl_keepends(obj.data)

        from .patch import FilePatch

        file_patch = FilePatch(
            old_path=sec.src_path,
            new_path=sec.dst_path,
            old_mode=sec.old_mode,
            new_mode=sec.new_mode or sec.idx_mode,
            hunks=hunks,
            binary=False,
        )
        result_lines = apply_patch_hunks(file_patch, original_lines)
        if result_lines is None:
            raise PatchCorruptError(
                f"Text hunks for {sec.diff_line.decode('utf-8', 'replace')} do not match "
                "the base file content"
            )
        result = b"".join(result_lines)
        sha = self.stage.write_object_bytes(b"blob", result)
        self.objects_written += 1
        sec.effective_mode = sec.new_mode or sec.idx_mode or (
            base_entry.mode if base_entry is not None else 0o100644
        )
        record = BlobRecord(sha=sha, size=len(result), spool=Path(), object_path=Path())
        self._record_result(sec, record)
        return lookahead if lookahead is not None else b""

    # -- tree reconstruction -------------------------------------------------

    def build_root_tree(self) -> str:
        if not self.changes:
            return self.base_tree

        affected: set[bytes] = {b""}
        for path in self.changes:
            parts = path.split(b"/")
            for i in range(1, len(parts)):
                affected.add(b"/".join(parts[:i]))

        new_tree_sha: dict[bytes, str | None] = {}
        # Deepest directories first; the root (b"") is always last.
        ordered_dirs = sorted(
            affected, key=lambda p: (p.count(b"/") if p else -1), reverse=True
        )
        for dirpath in ordered_dirs:
            entries = self._base_entries_for_dir(dirpath)
            prefix = b"" if dirpath == b"" else dirpath + b"/"

            # Apply direct file changes at this directory.
            for cpath, change in self.changes.items():
                if cpath == dirpath or not cpath.startswith(prefix):
                    continue
                rel = cpath[len(prefix) :]
                if b"/" in rel:
                    continue
                if change is None:
                    entries.pop(rel, None)
                else:
                    entries[rel] = (change.mode, change.sha.encode("ascii"))

            # Wire in every direct child directory that was rebuilt (this
            # covers both updated existing subtrees and newly created ones;
            # emptied directories are removed).
            for child_path, child_sha in new_tree_sha.items():
                if child_path == dirpath:
                    continue
                parent, _sep, name = child_path.rpartition(b"/")
                if parent != dirpath:
                    continue
                if child_sha is None:
                    entries.pop(name, None)
                else:
                    entries[name] = (stat.S_IFDIR, child_sha.encode("ascii"))

            if not entries:
                new_tree_sha[dirpath] = None
                continue

            ordered = sorted(entries.items(), key=lambda item: key_entry(item))
            payload = b"".join(
                serialize_tree(
                    ((name, mode, sha_hex) for name, (mode, sha_hex) in ordered)
                )
            )
            sha = self.stage.write_object_bytes(b"tree", payload)
            self.objects_written += 1
            new_tree_sha[dirpath] = sha

        root_sha = new_tree_sha.get(b"", self.base_tree)
        if root_sha is None:
            # Every file was deleted: publish the canonical empty tree.
            root_sha = self.stage.write_object_bytes(b"tree", b"")
            self.objects_written += 1
        return root_sha

    def _base_entries_for_dir(self, dirpath: bytes) -> dict[bytes, tuple[int, bytes]]:
        if dirpath == b"":
            root = self.tree_cache.get(b"") or self._load_base_tree(self.base_tree)
            return dict(root._entries)
        parts = dirpath.split(b"/")
        tree = self.tree_cache.get(b"") or self._load_base_tree(self.base_tree)
        current = b""
        for part in parts:
            current = part if not current else current + b"/" + part
            if part not in tree:
                return {}  # newly created directory
            mode, sha = tree[part]
            if not stat.S_ISDIR(int(mode)):
                raise BaseTreeMismatch(
                    f"Cannot build directory {dirpath.decode('utf-8', 'replace')}: "
                    f"{current.decode('utf-8', 'replace')} is a file"
                )
            cached = self.tree_cache.get(current)
            if cached is None:
                child = self.store[_id_to_hex(sha).encode("ascii")]  # type: ignore[index]
                if not isinstance(child, Tree):
                    raise BaseTreeMismatch(
                        f"Base tree {current.decode('utf-8', 'replace')} is not a directory"
                    )
                self.tree_cache[current] = child
                cached = child
            tree = cached
        return dict(tree._entries)


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _id_to_hex(sha: bytes | str) -> str:
    if isinstance(sha, str):
        return sha.lower()
    if len(sha) == 20:
        return binascii.hexlify(bytes(sha)).decode("ascii")
    return bytes(sha).decode("ascii").lower()


def _id_matches(patch_id: str, base_sha: str) -> bool:
    patch_id = patch_id.lower()
    if _is_zero_hex(patch_id):
        return True
    if len(patch_id) == 40:
        return patch_id == base_sha.lower()
    if len(patch_id) >= 4:
        return base_sha.lower().startswith(patch_id)
    # Extremely short abbreviations are ambiguous; require at least 4 hex.
    return False


def _parse_octal_mode(token: bytes) -> int:
    try:
        mode = int(token, 8)
    except ValueError as exc:
        raise PatchCorruptError(f"Invalid file mode {token!r}") from exc
    return mode


def _regular_mode(mode: int) -> int:
    """Normalize a patch mode to a regular-file Git mode."""
    if mode in (0o100644, 0o100755, 0o100664):
        return mode
    if mode & 0o111:
        return 0o100755
    return 0o100644


def _blob_size(store: object, sha_hex: str) -> int:
    obj = store[sha_hex.encode("ascii")]  # type: ignore[index]
    if isinstance(obj, Blob):
        return len(obj.data)
    raise BaseTreeMismatch(f"Base object {sha_hex} is not a blob")


def _as_binary_stream(patch: bytes | BinaryIO | str | os.PathLike[str]) -> BinaryIO:
    if isinstance(patch, (bytes, bytearray)):
        return io.BytesIO(bytes(patch))
    if hasattr(patch, "readline"):
        return patch  # type: ignore[return-value]
    if isinstance(patch, (str, os.PathLike)):
        return open(os.fspath(patch), "rb")  # noqa: SIM115 - caller contract via CLI
    raise BinaryPatchError(
        "patch must be a binary stream, bytes, or a path-like object"
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def apply_binary_patch_detailed(
    repo: object,
    patch: bytes | BinaryIO | str | os.PathLike[str],
    base_tree: str | bytes,
    *,
    max_inmemory_source: int = DEFAULT_MAX_INMEMORY_SOURCE,
) -> PatchApplyResult:
    """Apply a Git binary patch stream to ``base_tree`` in ``repo``.

    Args:
        repo: Path (``str``/``bytes``/``os.PathLike``) to a bare Git
            repository, an opened :class:`dulwich.repo.Repo`, or a Dulwich
            ``ObjectStore``.
        patch: A readable binary stream (file-like with ``readline``/``read``)
            holding the complete ``git diff --binary`` output.  ``bytes`` and
            a filesystem path are also accepted for convenience.  The stream
            is consumed exactly once and is never seeked.
        base_tree: Hex id (``str`` or 40 raw/hex bytes) of the tree the patch
            was generated from.  A commit id is accepted and resolved to its
            tree.
        max_inmemory_source: Maximum base-blob size kept in memory for delta
            application; larger loose blobs are spooled.

    Returns:
        :class:`PatchApplyResult` with ``tree`` the new root tree hex id.

    Raises:
        PatchCorruptError: the patch is damaged or its delta violates bounds.
        BaseTreeMismatch: the patch pre-image does not match ``base_tree``.
        PatchUnsupportedError: unsupported patch construct.
        BinaryPatchError: other usage / repository problems.
    """
    stream = _as_binary_stream(patch)
    owns_stream = isinstance(patch, (str, os.PathLike))
    applier: _PatchApplier | None = None
    try:
        applier = _PatchApplier(repo, base_tree, max_inmemory_source=max_inmemory_source)
        try:
            applier.run(stream)
            root_tree = applier.build_root_tree()
            written = applier.stage.publish()
        except BinaryPatchError:
            raise
        except (ValueError, zlib.error, binascii.Error, KeyError, IndexError, struct.error) as exc:
            raise PatchCorruptError(f"Malformed binary patch: {exc}") from exc
        return PatchApplyResult(
            tree=root_tree,
            changes=list(applier.change_order),
            objects_written=written,
        )
    finally:
        if applier is not None:
            applier.close()
        if owns_stream:
            stream.close()


def apply_binary_patch(
    repo: object,
    patch: bytes | BinaryIO | str | os.PathLike[str],
    base_tree: str | bytes,
    *,
    max_inmemory_source: int = DEFAULT_MAX_INMEMORY_SOURCE,
) -> str:
    """Apply a Git binary patch and return the new root tree id (hex string).

    This is the primary interface for the build service.  The returned id is
    readable from the same bare repository immediately after the call.  See
    :func:`apply_binary_patch_detailed` for the full result and error
    semantics.
    """
    return apply_binary_patch_detailed(
        repo,
        patch,
        base_tree,
        max_inmemory_source=max_inmemory_source,
    ).tree


#: Descriptive alias matching the task wording.
apply_git_binary_patch = apply_binary_patch

#: Additional descriptive aliases for callers that name the tree operation.
apply_binary_patch_to_tree = apply_binary_patch
apply_patch_to_tree = apply_binary_patch
apply_tree_patch = apply_binary_patch


# ---------------------------------------------------------------------------
# Command line interface
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m dulwich.binary_patch",
        description="Apply a Git binary patch to a tree in a bare object store.",
    )
    parser.add_argument("--repo", required=True, help="Path to the bare Git repository")
    parser.add_argument("--base-tree", required=True, help="Hex id of the base tree")
    parser.add_argument(
        "patch",
        nargs="?",
        default="-",
        help="Patch file path, or '-' to read the patch from stdin (default)",
    )
    args = parser.parse_args(argv)

    if args.patch == "-":
        patch_stream: BinaryIO = sys.stdin.buffer
        close_after = False
    else:
        patch_stream = open(args.patch, "rb")
        close_after = True
    try:
        try:
            tree = apply_binary_patch(args.repo, patch_stream, args.base_tree)
        except PatchCorruptError as exc:
            print(f"patch corrupt: {exc}", file=sys.stderr)
            return 2
        except BaseTreeMismatch as exc:
            print(f"base tree mismatch: {exc}", file=sys.stderr)
            return 3
        except PatchUnsupportedError as exc:
            print(f"unsupported patch: {exc}", file=sys.stderr)
            return 4
        except BinaryPatchError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 5
        print(tree)
        return 0
    finally:
        if close_after:
            patch_stream.close()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
