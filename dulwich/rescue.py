# rescue.py -- Salvage complete branches from damaged SHA-1 pack backups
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

"""Rescue recoverable Git branches from a damaged SHA-1 pack.

This module is intentionally streaming and does not memory-map the source
pack.  The companion v2 index is parsed directly so that a damaged region in
the middle or at the tail cannot prevent random access to objects that are
still intact at their recorded offsets.

The public entry point is :func:`rescue_pack_bundle`.  It verifies every
object reachable from each requested branch, including delta resolution and
the reconstructed SHA-1 object id, and writes a Git bundle v2 containing
only the branches whose complete closure is recoverable.
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import tempfile
import zlib
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

__all__ = [
    "BranchRequest",
    "BranchRescueResult",
    "RescueResult",
    "PackSalvager",
    "rescue_pack_bundle",
    "rescue_branches",
    "rescue_bundle",
    "main",
]

PACK_MAGIC = b"PACK"
INDEX_MAGIC = b"\xfftOc"

OBJ_COMMIT = 1
OBJ_TREE = 2
OBJ_BLOB = 3
OBJ_TAG = 4
OFS_DELTA = 6
REF_DELTA = 7

_NORMAL_TYPES = {
    OBJ_COMMIT: "commit",
    OBJ_TREE: "tree",
    OBJ_BLOB: "blob",
    OBJ_TAG: "tag",
}

# The operational guarantee in the task is 2 MiB expanded objects.  The larger
# limit only protects the streaming decompressor from a wildly incorrect
# header; ordinary backups never approach it.
MAX_RECOVERED_BYTES = 32 * 1024 * 1024
ZLIB_CHUNK = 16 * 1024
DEFAULT_CACHE_BYTES = 16 * 1024 * 1024

GITLINK_MODE = 0o160000
TREE_MODE_MASK = 0o170000
TREE_MODE = 0o040000


class RescueError(Exception):
    """Base class for rescue failures."""


class PackFormatError(RescueError):
    """The pack or index is not a usable SHA-1 Git pack/index."""


class ObjectRecoveryError(RescueError):
    """A particular object or branch closure cannot be recovered."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        oid: bytes | None = None,
        offset: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.oid = oid
        self.offset = offset


@dataclass(frozen=True)
class BranchRequest:
    """A branch name as recorded in the backup manifest and its commit id."""

    name: str
    commit_id: str


@dataclass
class BranchRescueResult:
    """Recovery outcome for one requested branch."""

    name: str
    requested_commit: str
    ref: str | None = None
    status: str = "failed"  # "recovered" or "failed"
    commit_id: str | None = None
    error_code: str | None = None
    reason: str | None = None
    missing_object: str | None = None
    offset: int | None = None
    objects_verified: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "requested_commit": self.requested_commit,
            "ref": self.ref,
            "status": self.status,
            "commit_id": self.commit_id,
            "error_code": self.error_code,
            "reason": self.reason,
            "missing_object": self.missing_object,
            "offset": self.offset,
            "objects_verified": self.objects_verified,
        }


@dataclass
class RescueResult:
    """Overall rescue result and per-branch outcomes."""

    success: bool
    bundle_path: str | None
    branches: list[BranchRescueResult]
    object_count: int = 0
    bundle_size: int = 0
    fatal_error: str | None = None

    @property
    def recovered_branches(self) -> list[BranchRescueResult]:
        return [branch for branch in self.branches if branch.status == "recovered"]

    @property
    def failed_branches(self) -> list[BranchRescueResult]:
        return [branch for branch in self.branches if branch.status == "failed"]

    def to_dict(self) -> dict[str, Any]:
        return {
            "success": self.success,
            "ok": self.success,
            "bundle_path": self.bundle_path,
            "object_count": self.object_count,
            "bundle_size": self.bundle_size,
            "fatal_error": self.fatal_error,
            "recovered_branches": [b.to_dict() for b in self.recovered_branches],
            "failed_branches": [b.to_dict() for b in self.failed_branches],
            "branches": [b.to_dict() for b in self.branches],
        }


@dataclass
class _RecoveredObject:
    oid: bytes
    type_num: int
    data: bytes


class _BoundedObjectCache:
    """Small byte-bounded LRU cache for reconstructed objects."""

    def __init__(self, max_bytes: int) -> None:
        self._max_bytes = max_bytes
        self._entries: OrderedDict[bytes, _RecoveredObject] = OrderedDict()
        self._total_bytes = 0

    def get(self, oid: bytes) -> _RecoveredObject | None:
        obj = self._entries.get(oid)
        if obj is not None:
            self._entries.move_to_end(oid)
        return obj

    def put(self, obj: _RecoveredObject) -> None:
        size = len(obj.data)
        if size > self._max_bytes:
            return
        if obj.oid in self._entries:
            old = self._entries[obj.oid]
            self._total_bytes -= len(old.data)
            self._entries.move_to_end(obj.oid)
        self._entries[obj.oid] = obj
        self._total_bytes += size
        while self._total_bytes > self._max_bytes and self._entries:
            _, old = self._entries.popitem(last=False)
            self._total_bytes -= len(old.data)


class _PackIndexV2:
    """Minimal streaming parser for a SHA-1 pack index version 2."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = os.fspath(path)
        self._fd = os.open(self.path, os.O_RDONLY)
        self.by_sha: dict[bytes, int] = {}
        self.by_offset: dict[int, bytes] = {}
        self.count = 0
        try:
            magic = os.pread(self._fd, 4, 0)
            if magic != INDEX_MAGIC:
                raise PackFormatError(
                    f"索引 {self.path!r} 不是 Git pack index v2（magic={magic!r}）"
                )
            version_bytes = os.pread(self._fd, 4, 4)
            if len(version_bytes) != 4:
                raise PackFormatError("索引头部不完整")
            (version,) = struct.unpack(">I", version_bytes)
            if version != 2:
                raise PackFormatError(f"仅支持 v2 索引，实际版本为 {version}")

            fanout_bytes = os.pread(self._fd, 256 * 4, 8)
            if len(fanout_bytes) != 256 * 4:
                raise PackFormatError("索引 fan-out 表不完整")
            fanout = struct.unpack(">256I", fanout_bytes)
            count = fanout[-1]
            for i in range(1, 256):
                if fanout[i] < fanout[i - 1]:
                    raise PackFormatError("索引 fan-out 表不是单调递增的")

            file_size = os.fstat(self._fd).st_size
            names_start = 8 + 256 * 4
            crc_start = names_start + 20 * count
            offset_start = crc_start + 4 * count
            large_offset_start = offset_start + 4 * count
            if file_size < large_offset_start:
                raise PackFormatError(
                    f"索引声称有 {count} 个对象，但文件只有 {file_size} 字节"
                )

            names_blob = os.pread(self._fd, 20 * count, names_start)
            offsets_blob = os.pread(self._fd, 4 * count, offset_start)
            if len(names_blob) != 20 * count or len(offsets_blob) != 4 * count:
                raise PackFormatError("索引对象名或偏移表被截断")

            for i in range(count):
                sha = names_blob[i * 20 : (i + 1) * 20]
                (offset_value,) = struct.unpack_from(">I", offsets_blob, i * 4)
                if offset_value & 0x80000000:
                    large_index = offset_value & 0x7FFFFFFF
                    large_pos = large_offset_start + large_index * 8
                    large_bytes = os.pread(self._fd, 8, large_pos)
                    if len(large_bytes) != 8:
                        raise PackFormatError("64 位 pack 偏移表被截断")
                    (offset,) = struct.unpack(">Q", large_bytes)
                else:
                    offset = offset_value

                if sha in self.by_sha or offset in self.by_offset:
                    raise PackFormatError("索引中存在重复的对象 ID 或偏移")
                self.by_sha[sha] = offset
                self.by_offset[offset] = sha
            self.count = count
        except BaseException:
            os.close(self._fd)
            raise

    def close(self) -> None:
        os.close(self._fd)


class _PackFile:
    """Read-only buffered pack access with explicit random offsets."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = os.fspath(path)
        try:
            self.file = open(self.path, "rb", buffering=ZLIB_CHUNK * 4)
            header = self.file.read(12)
            if len(header) != 12:
                raise PackFormatError("pack 头部不足 12 字节")
            if header[:4] != PACK_MAGIC:
                raise PackFormatError(
                    f"pack {self.path!r} 缺少 PACK 魔数（实际 {header[:4]!r}）"
                )
            (version,) = struct.unpack(">I", header[4:8])
            if version not in (2, 3):
                raise PackFormatError(f"不支持的 pack 版本: {version}")
            (self.num_objects,) = struct.unpack(">I", header[8:12])
            self.size = os.fstat(self.file.fileno()).st_size
        except BaseException:
            if hasattr(self, "file"):
                self.file.close()
            raise

    def read_byte(self, offset: int | None = None) -> int:
        if offset is not None:
            self.file.seek(offset)
        byte = self.file.read(1)
        if not byte:
            location = offset if offset is not None else self.file.tell()
            raise ObjectRecoveryError(
                "pack_truncated",
                f"pack 在偏移 {location} 附近意外结束",
                offset=offset,
            )
        return byte[0]

    def close(self) -> None:
        self.file.close()


class PackSalvager:
    """Verify and reconstruct objects from one possibly damaged pack."""

    def __init__(
        self,
        pack_path: str | os.PathLike[str],
        index_path: str | os.PathLike[str],
        *,
        cache_max_bytes: int = DEFAULT_CACHE_BYTES,
    ) -> None:
        self.index = _PackIndexV2(index_path)
        try:
            self.pack = _PackFile(pack_path)
        except BaseException:
            self.index.close()
            raise
        self._cache = _BoundedObjectCache(cache_max_bytes)
        self._failures: dict[bytes, ObjectRecoveryError] = {}
        self.closed = False

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self.index.close()
            self.pack.close()

    def __enter__(self) -> PackSalvager:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def load(self, oid: bytes | str, chain: Sequence[bytes] = ()) -> _RecoveredObject:
        """Load and fully verify one object, resolving pack deltas."""

        raw_oid = normalize_object_id(oid)
        if raw_oid in chain:
            raise ObjectRecoveryError(
                "delta_cycle",
                f"差量基链出现循环，无法恢复对象 {raw_oid.hex()}",
                oid=raw_oid,
            )
        previous = self._failures.get(raw_oid)
        if previous is not None:
            raise ObjectRecoveryError(
                previous.code,
                previous.message,
                oid=previous.oid or raw_oid,
                offset=previous.offset,
            )
        cached = self._cache.get(raw_oid)
        if cached is not None:
            return cached

        try:
            obj = self._resolve(raw_oid, tuple(chain) + (raw_oid,))
        except ObjectRecoveryError as exc:
            if exc.oid is None:
                exc.oid = raw_oid
            self._failures[raw_oid] = exc
            raise
        self._cache.put(obj)
        return obj

    def _resolve(self, oid: bytes, chain: tuple[bytes, ...]) -> _RecoveredObject:
        offset = self.index.by_sha.get(oid)
        if offset is None:
            raise ObjectRecoveryError(
                "object_not_in_index",
                f"配套 v2 索引中没有对象 {oid.hex()} 的偏移记录",
                oid=oid,
            )
        return self._read_object_at(oid, offset, chain)

    def _read_zlib_stream(
        self,
        expected_size: int,
        *,
        what: str,
        offset: int,
    ) -> bytes:
        decompressor = zlib.decompressobj()
        output = bytearray()
        f = self.pack.file

        while True:
            chunk = f.read(ZLIB_CHUNK)
            if not chunk:
                raise ObjectRecoveryError(
                    "pack_truncated",
                    f"{what} 的 zlib 数据在偏移 {offset} 之后被截断",
                    offset=offset,
                )
            try:
                part = decompressor.decompress(chunk, MAX_RECOVERED_BYTES - len(output))
            except zlib.error as exc:
                raise ObjectRecoveryError(
                    "zlib_corrupt",
                    f"{what} 的 zlib 流损坏（偏移 {offset}）: {exc}",
                    offset=offset,
                ) from exc
            if part:
                output.extend(part)
            if len(output) >= MAX_RECOVERED_BYTES and not decompressor.eof:
                raise ObjectRecoveryError(
                    "object_too_large",
                    f"{what} 展开后达到安全上限 {MAX_RECOVERED_BYTES} 字节",
                    offset=offset,
                )
            if len(output) > MAX_RECOVERED_BYTES:
                raise ObjectRecoveryError(
                    "object_too_large",
                    f"{what} 展开后超过安全上限 {MAX_RECOVERED_BYTES} 字节",
                    offset=offset,
                )
            if decompressor.eof:
                try:
                    decompressor.flush()
                except zlib.error as exc:
                    raise ObjectRecoveryError(
                        "zlib_corrupt",
                        f"{what} 的 zlib 校验失败（偏移 {offset}）: {exc}",
                        offset=offset,
                    ) from exc
                data = bytes(output)
                if len(data) != expected_size:
                    raise ObjectRecoveryError(
                        "object_length_mismatch",
                        f"{what} 头部声明长度 {expected_size}，实际解压长度 "
                        f"{len(data)}（偏移 {offset}）",
                        offset=offset,
                    )
                return data

    def _read_object_at(
        self,
        expected_oid: bytes,
        offset: int,
        chain: tuple[bytes, ...],
    ) -> _RecoveredObject:
        f = self.pack.file
        try:
            first = self.pack.read_byte(offset)
        except OSError as exc:
            raise ObjectRecoveryError(
                "pack_read_error", f"无法读取偏移 {offset}: {exc}", offset=offset
            ) from exc

        type_num = (first >> 4) & 0x07
        declared_size = first & 0x0F
        shift = 4
        continuation = first
        while continuation & 0x80:
            byte = self.pack.read_byte(offset=None)
            continuation = byte
            declared_size |= (byte & 0x7F) << shift
            shift += 7

        base_sha: bytes | None = None
        base_offset: int | None = None

        if type_num == OFS_DELTA:
            encoded_base: list[int] = []
            while True:
                byte = self.pack.read_byte()
                encoded_base.append(byte)
                if not byte & 0x80:
                    break
            relative = encoded_base[0] & 0x7F
            for byte in encoded_base[1:]:
                relative += 1
                relative <<= 7
                relative += byte & 0x7F
            if relative == 0:
                raise ObjectRecoveryError(
                    "delta_cycle",
                    f"OFS_DELTA 在偏移 {offset} 引用了自身（相对偏移为 0）",
                    oid=expected_oid,
                    offset=offset,
                )
            base_offset = offset - relative
            if base_offset < 0 or base_offset >= self.pack.size:
                raise ObjectRecoveryError(
                    "delta_base_missing",
                    f"OFS_DELTA {expected_oid.hex()} 的基对象偏移 {base_offset} "
                    f"超出 pack 范围（对象偏移 {offset}）",
                    oid=expected_oid,
                    offset=offset,
                )
        elif type_num == REF_DELTA:
            base_sha = f.read(20)
            if len(base_sha) != 20:
                raise ObjectRecoveryError(
                    "pack_truncated",
                    f"REF_DELTA {expected_oid.hex()} 的基对象 SHA 不完整",
                    oid=expected_oid,
                    offset=offset,
                )
        elif type_num not in _NORMAL_TYPES:
            raise ObjectRecoveryError(
                "unsupported_pack_type",
                f"偏移 {offset} 的 pack 对象类型编号 {type_num} 不受支持",
                oid=expected_oid,
                offset=offset,
            )

        what = f"对象 {expected_oid.hex()}"
        payload = self._read_zlib_stream(
            declared_size, what=what, offset=offset
        )

        if type_num in _NORMAL_TYPES:
            actual_oid = hash_object_id(type_num, payload)
            if actual_oid != expected_oid:
                raise ObjectRecoveryError(
                    "object_hash_mismatch",
                    f"偏移 {offset} 的 {_NORMAL_TYPES[type_num]} 重建后 ID 为 "
                    f"{actual_oid.hex()}，与索引/清单记录的 {expected_oid.hex()} 不一致",
                    oid=expected_oid,
                    offset=offset,
                )
            return _RecoveredObject(expected_oid, type_num, payload)

        # Delta entry: payload is the decoded delta instruction stream.
        if type_num == REF_DELTA:
            assert base_sha is not None
            base = self.load(base_sha, chain)
        else:
            assert base_offset is not None
            base_oid = self.index.by_offset.get(base_offset)
            if base_oid is None:
                raise ObjectRecoveryError(
                    "delta_base_missing",
                    f"OFS_DELTA {expected_oid.hex()} 的基偏移 {base_offset} "
                    "在 v2 索引中没有对应对象",
                    oid=expected_oid,
                    offset=offset,
                )
            base = self.load(base_oid, chain)

        try:
            # Dulwich's tested delta decoder implements Git's patch-delta
            # semantics and performs all bounds checks.
            from dulwich.pack import apply_delta

            delta_chunks = apply_delta(base.data, payload)
            result = b"".join(delta_chunks)
        except ObjectRecoveryError:
            raise
        except Exception as exc:  # noqa: BLE001 - any decoder failure means loss
            raise ObjectRecoveryError(
                "delta_corrupt",
                f"差量对象 {expected_oid.hex()} 无法基于基对象 "
                f"{base.oid.hex()} 应用: {type(exc).__name__}: {exc}",
                oid=expected_oid,
                offset=offset,
            ) from exc

        target_type = base.type_num
        if target_type not in _NORMAL_TYPES:
            raise ObjectRecoveryError(
                "delta_base_type_invalid",
                f"差量基对象 {base.oid.hex()} 的类型 {target_type} 不是完整 Git 对象",
                oid=expected_oid,
                offset=offset,
            )
        actual_oid = hash_object_id(target_type, result)
        if actual_oid != expected_oid:
            raise ObjectRecoveryError(
                "object_hash_mismatch",
                f"差量对象 {expected_oid.hex()} 应用后重建出 {actual_oid.hex()}，"
                "与记录的对象 ID 不一致（差量或基对象已损坏）",
                oid=expected_oid,
                offset=offset,
            )
        return _RecoveredObject(expected_oid, target_type, result)


def hash_object_id(type_num: int, data: bytes) -> bytes:
    """Return the SHA-1 object id for a canonical Git object payload."""

    type_name = _NORMAL_TYPES[type_num].encode("ascii")
    header = type_name + b" " + str(len(data)).encode("ascii") + b"\x00"
    return hashlib.sha1(header + data).digest()


def normalize_object_id(value: str | bytes) -> bytes:
    """Normalize a 40-character hex or 20-byte raw SHA-1 id."""

    if isinstance(value, bytes):
        if len(value) == 20:
            return value
        if len(value) == 40:
            try:
                return bytes.fromhex(value.decode("ascii"))
            except (UnicodeDecodeError, ValueError) as exc:
                raise ValueError(f"非法 SHA-1: {value!r}") from exc
    if isinstance(value, str):
        text = value.strip().lower()
        if len(text) == 40:
            try:
                return bytes.fromhex(text)
            except ValueError as exc:
                raise ValueError(f"非法 SHA-1: {value!r}") from exc
    raise ValueError(f"需要 40 位十六进制 SHA-1，得到 {value!r}")


def normalize_branch_ref(name: str | bytes) -> str:
    """Convert a recorded branch name to a full bundle ref name."""

    if isinstance(name, bytes):
        name = name.decode("utf-8")
    ref = name.strip()
    if not ref:
        raise ValueError("分支名不能为空")
    if not ref.startswith("refs/"):
        ref = "refs/heads/" + ref.lstrip("/")

    from dulwich.refs import check_ref_format

    if not check_ref_format(ref.encode("utf-8")):
        raise ValueError(f"非法 Git 分支引用名: {name!r} -> {ref!r}")
    return ref


def _as_text(value: str | bytes) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _commit_text(value: str | bytes) -> str:
    if isinstance(value, bytes) and len(value) == 20:
        return value.hex()
    return _as_text(value).strip()


def _coerce_requests(branches: BranchInput) -> list[BranchRequest]:
    if isinstance(branches, BranchRequest):
        return [
            BranchRequest(
                name=_as_text(branches.name),
                commit_id=_commit_text(branches.commit_id),
            )
        ]
    if isinstance(branches, Mapping):
        return [
            BranchRequest(name=_as_text(name), commit_id=_commit_text(commit_id))
            for name, commit_id in branches.items()
        ]
    if isinstance(branches, (str, bytes)):
        raise TypeError("branches 必须是分支映射或 (name, commit_id) 序列")

    requests: list[BranchRequest] = []
    for item in branches:
        if isinstance(item, BranchRequest):
            requests.append(
                BranchRequest(
                    name=_as_text(item.name),
                    commit_id=_commit_text(item.commit_id),
                )
            )
        elif isinstance(item, Mapping):
            name = item.get("name") or item.get("branch") or item.get("ref")
            commit = (
                item.get("commit_id")
                or item.get("commit")
                or item.get("sha")
                or item.get("id")
            )
            if name is None or commit is None:
                raise ValueError(f"分支记录缺少 name/commit_id: {item!r}")
            requests.append(
                BranchRequest(name=_as_text(name), commit_id=_commit_text(commit))
            )
        elif isinstance(item, (tuple, list)) and len(item) == 2:
            requests.append(
                BranchRequest(name=_as_text(item[0]), commit_id=_commit_text(item[1]))
            )
        elif isinstance(item, str) and "=" in item:
            name, commit = item.split("=", 1)
            requests.append(BranchRequest(name=name.strip(), commit_id=commit.strip()))
        else:
            raise TypeError(f"无法识别的分支记录: {item!r}")
    if not requests:
        raise ValueError("至少需要一个分支记录")
    return requests


BranchInput = Mapping[str, str] | Sequence[BranchRequest | tuple[str, str] | Mapping[str, Any] | str] | BranchRequest


def parse_commit_headers(data: bytes) -> tuple[bytes, list[bytes]]:
    """Parse tree and parent ids from a verified commit object."""

    tree: bytes | None = None
    parents: list[bytes] = []
    pos = 0
    while True:
        newline = data.find(b"\n", pos)
        if newline < 0:
            raise ObjectRecoveryError(
                "commit_parse", "提交对象缺少头部结束换行", oid=None
            )
        line = data[pos:newline]
        pos = newline + 1
        if not line:
            break
        if line.startswith(b"tree "):
            try:
                tree = normalize_object_id(line[5:].strip().decode("ascii"))
            except ValueError as exc:
                raise ObjectRecoveryError(
                    "commit_parse", f"提交 tree 字段非法: {line!r}"
                ) from exc
        elif line.startswith(b"parent "):
            try:
                parents.append(
                    normalize_object_id(line[7:].strip().decode("ascii"))
                )
            except ValueError as exc:
                raise ObjectRecoveryError(
                    "commit_parse", f"提交 parent 字段非法: {line!r}"
                ) from exc
    if tree is None:
        raise ObjectRecoveryError("commit_parse", "提交对象缺少 tree 字段")
    return tree, parents


def parse_tag_target(data: bytes) -> bytes:
    """Parse the target object id from an annotated tag."""

    pos = 0
    while True:
        newline = data.find(b"\n", pos)
        if newline < 0:
            raise ObjectRecoveryError("tag_parse", "标签对象头部不完整")
        line = data[pos:newline]
        pos = newline + 1
        if not line:
            break
        if line.startswith(b"object "):
            try:
                return normalize_object_id(line[7:].strip().decode("ascii"))
            except ValueError as exc:
                raise ObjectRecoveryError("tag_parse", "标签 object 字段非法") from exc
    raise ObjectRecoveryError("tag_parse", "标签对象缺少 object 字段")


def parse_tree_entries(data: bytes) -> list[tuple[int, bytes, bytes]]:
    """Parse canonical tree entries as (mode, name, raw sha)."""

    entries: list[tuple[int, bytes, bytes]] = []
    pos = 0
    while pos < len(data):
        space = data.find(b" ", pos)
        if space < 0:
            raise ObjectRecoveryError("tree_parse", "树条目缺少模式与名称分隔空格")
        mode_text = data[pos:space]
        nul = data.find(b"\x00", space + 1)
        if nul < 0 or nul + 21 > len(data):
            raise ObjectRecoveryError("tree_parse", "树条目缺少 NUL 或 20 字节对象 ID")
        name = data[space + 1 : nul]
        oid = data[nul + 1 : nul + 21]
        try:
            mode = int(mode_text, 8)
        except ValueError as exc:
            raise ObjectRecoveryError(
                "tree_parse", f"树模式不是八进制: {mode_text!r}"
            ) from exc
        entries.append((mode, name, oid))
        pos = nul + 21
    return entries


def collect_branch_closure(
    salvager: PackSalvager, root_oid: bytes
) -> list[bytes]:
    """Return all graph object ids for one branch, verifying every object.

    The returned list is in traversal order and contains each reachable graph
    object exactly once.  Delta bases are resolved and verified by
    :class:`PackSalvager`, but the exported bundle re-encodes graph objects as
    ordinary full objects.
    """

    ids: list[bytes] = []
    seen: set[bytes] = set()
    stack: list[bytes] = [root_oid]

    while stack:
        oid = stack.pop()
        if oid in seen:
            continue
        obj = salvager.load(oid)
        seen.add(oid)
        ids.append(oid)

        if obj.type_num == OBJ_COMMIT:
            tree, parents = parse_commit_headers(obj.data)
            stack.append(tree)
            stack.extend(parents)
        elif obj.type_num == OBJ_TREE:
            for mode, _name, child_oid in parse_tree_entries(obj.data):
                # A gitlink is a submodule commit in another repository; its
                # object is explicitly outside this backup's closure.
                if mode == GITLINK_MODE:
                    continue
                stack.append(child_oid)
        elif obj.type_num == OBJ_TAG:
            stack.append(parse_tag_target(obj.data))
        elif obj.type_num == OBJ_BLOB:
            pass
        else:  # pragma: no cover - _read_object_at already rejects this
            raise ObjectRecoveryError(
                "unsupported_object_type", f"不支持的对象类型 {obj.type_num}"
            )

    return ids


class _BundlePackData:
    """Dulwich PackDataLike wrapper that streams the selected plan."""

    def __init__(
        self,
        plan: Sequence[bytes],
        salvager: PackSalvager,
        object_format: Any,
    ) -> None:
        self._plan = plan
        self._salvager = salvager
        self.object_format = object_format

    def __len__(self) -> int:
        return len(self._plan)

    def iter_unpacked(self) -> Iterable[Any]:
        from dulwich.pack import UnpackedObject

        for oid in self._plan:
            obj = self._salvager.load(oid)
            yield UnpackedObject(
                obj.type_num,
                decomp_chunks=[obj.data],
                sha=oid,
                hash_func=hashlib.sha1,
            )

    def close(self) -> None:
        return None


def write_rescue_bundle(
    output_path: str | os.PathLike[str],
    accepted_refs: Sequence[tuple[bytes, bytes]],
    plan: Sequence[bytes],
    salvager: PackSalvager,
) -> Path:
    """Write a bundle v2 via Dulwich's bundle/pack writers."""

    from dulwich.bundle import Bundle, write_bundle
    from dulwich.object_format import SHA1

    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".tmp", dir=str(output.parent)
    )
    os.close(fd)
    temporary = Path(temporary_name)

    bundle = Bundle()
    bundle.version = 2
    bundle.capabilities = {}
    bundle.prerequisites = []
    bundle.references = {
        ref: oid.hex().encode("ascii") for ref, oid in accepted_refs
    }
    bundle.pack_data = _BundlePackData(plan, salvager, SHA1)

    try:
        with temporary.open("wb") as bundle_file:
            write_bundle(bundle_file, bundle)
        os.replace(temporary, output)
        # mkstemp creates mode 0600; a bundle is normally a shareable artifact.
        os.chmod(output, 0o644)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    finally:
        bundle.close()
    return output


def rescue_pack_bundle(
    pack_path: str | os.PathLike[str],
    index_path: str | os.PathLike[str],
    branches: BranchInput,
    output_path: str | os.PathLike[str] | None = None,
    *,
    cache_max_bytes: int = DEFAULT_CACHE_BYTES,
) -> RescueResult:
    """Recover all fully intact requested branches into a Git bundle v2.

    Args:
        pack_path: Path to the possibly truncated/corrupt SHA-1 pack.
        index_path: Path to the separately retained complete v2 ``.idx``.
        branches: Branch records as ``{name: commit_sha}``, a sequence of
            ``(name, commit_sha)`` pairs, :class:`BranchRequest` objects,
            mappings, or ``"name=sha"`` strings.
        output_path: Destination bundle path.  Defaults to
            ``rescued-git-bundle.bundle`` in the current directory.
        cache_max_bytes: Maximum reconstructed-object cache size in bytes.

    Returns:
        A :class:`RescueResult` with the bundle path and one outcome per
        requested branch.  Corrupt branches are reported rather than raising.
        If no branch is recoverable, ``success`` is false and no bundle is
        left at ``output_path``.
    """

    requests = _coerce_requests(branches)
    results = [
        BranchRescueResult(name=request.name, requested_commit=request.commit_id)
        for request in requests
    ]

    pending: list[tuple[BranchRequest, BranchRescueResult]] = []
    for request, result in zip(requests, results):
        try:
            result.ref = normalize_branch_ref(request.name)
        except ValueError as exc:
            result.status = "failed"
            result.error_code = "invalid_branch_name"
            result.reason = str(exc)
            continue
        try:
            root_oid = normalize_object_id(request.commit_id)
            result.commit_id = root_oid.hex()
        except ValueError as exc:
            result.status = "failed"
            result.error_code = "invalid_commit_id"
            result.reason = str(exc)
            continue
        pending.append((request, result))

    if not pending:
        return RescueResult(
            success=False,
            bundle_path=None,
            branches=results,
            fatal_error="没有任何分支记录具有合法的分支名和 SHA-1 提交 ID",
        )

    try:
        salvager = PackSalvager(
            pack_path, index_path, cache_max_bytes=cache_max_bytes
        )
    except Exception as exc:  # noqa: BLE001 - report as a fatal backup error
        message = f"无法打开或解析备份 pack/索引: {type(exc).__name__}: {exc}"
        for _request, result in pending:
            result.status = "failed"
            result.error_code = "backup_unreadable"
            result.reason = message
        return RescueResult(
            success=False,
            bundle_path=None,
            branches=results,
            fatal_error=message,
        )

    accepted: list[tuple[BranchRescueResult, bytes, bytes]] = []
    plan: list[bytes] = []
    planned: set[bytes] = set()

    try:
        for _request, result in pending:
            assert result.commit_id is not None and result.ref is not None
            root_oid = bytes.fromhex(result.commit_id)
            try:
                branch_ids = collect_branch_closure(salvager, root_oid)
            except ObjectRecoveryError as exc:
                result.status = "failed"
                result.error_code = exc.code
                result.reason = exc.message
                result.missing_object = (
                    exc.oid.hex() if exc.oid is not None else None
                )
                result.offset = exc.offset
                continue
            except Exception as exc:  # noqa: BLE001 - isolate one branch
                result.status = "failed"
                result.error_code = "validation_error"
                result.reason = f"{type(exc).__name__}: {exc}"
                continue

            result.status = "recovered"
            result.objects_verified = len(branch_ids)
            accepted.append((result, root_oid, result.ref.encode("utf-8")))
            for oid in branch_ids:
                if oid not in planned:
                    planned.add(oid)
                    plan.append(oid)

        if not accepted:
            return RescueResult(
                success=False,
                bundle_path=None,
                branches=results,
                object_count=0,
                fatal_error="所有请求分支的完整对象闭包均无法通过原始对象 ID 验证",
            )

        if output_path is None:
            output_path = Path.cwd() / "rescued-git-bundle.bundle"
        output = write_rescue_bundle(
            output_path,
            [(ref, root_oid) for _result, root_oid, ref in accepted],
            plan,
            salvager,
        )
        return RescueResult(
            success=True,
            bundle_path=str(output),
            branches=results,
            object_count=len(plan),
            bundle_size=output.stat().st_size,
        )
    except Exception as exc:  # noqa: BLE001 - never leave partial success ambiguous
        return RescueResult(
            success=False,
            bundle_path=None,
            branches=results,
            object_count=len(plan),
            fatal_error=f"写出 Git bundle 失败: {type(exc).__name__}: {exc}",
        )
    finally:
        salvager.close()


# Descriptive aliases for callers that prefer another verb.
rescue_branches = rescue_pack_bundle
rescue_bundle = rescue_pack_bundle


def _parse_branch_spec(spec: str) -> BranchRequest:
    if "=" not in spec:
        raise ValueError(f"分支参数必须是 NAME=COMMIT_SHA，收到: {spec!r}")
    name, commit_id = spec.split("=", 1)
    return BranchRequest(name=name.strip(), commit_id=commit_id.strip())


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="从可能损坏的 SHA-1 Git pack 和配套 v2 索引中抢救分支并写出 bundle v2"
    )
    parser.add_argument("--pack", required=True, help="输入 .pack 路径（只读）")
    parser.add_argument(
        "--index",
        "--index-path",
        dest="index_path",
        required=True,
        help="配套的 v2 .idx 路径（只读）",
    )
    parser.add_argument("--output", "-o", required=True, help="输出 bundle 路径")
    parser.add_argument(
        "--branch",
        action="append",
        default=[],
        metavar="NAME=COMMIT_SHA",
        help="要抢救的分支，可重复；短名会规范化为 refs/heads/NAME",
    )
    parser.add_argument(
        "--branches-file",
        help="JSON 文件：{\"main\": \"<sha>\"} 或 [{\"name\": ..., \"commit_id\": ...}]",
    )
    parser.add_argument(
        "--cache-mib",
        type=int,
        default=DEFAULT_CACHE_BYTES // (1024 * 1024),
        help="重建对象的 LRU 缓存上限 MiB（默认 16）",
    )
    args = parser.parse_args(argv)

    branches: list[BranchRequest] = []
    try:
        branches.extend(_parse_branch_spec(spec) for spec in args.branch)
    except ValueError as exc:
        parser.error(str(exc))
    if args.branches_file:
        with open(args.branches_file, "r", encoding="utf-8") as handle:
            loaded = json.load(handle)
        if isinstance(loaded, Mapping) and isinstance(loaded.get("branches"), list):
            loaded = loaded["branches"]
        branches.extend(_coerce_requests(loaded))
    if not branches:
        parser.error("至少需要一个 --branch NAME=SHA 或 --branches-file")

    result = rescue_pack_bundle(
        args.pack,
        args.index_path,
        branches,
        args.output,
        cache_max_bytes=max(1, args.cache_mib) * 1024 * 1024,
    )
    print(json.dumps(result.to_dict(), ensure_ascii=True, indent=2))
    return 0 if result.success else 2


if __name__ == "__main__":  # pragma: no cover
    import sys

    if __package__ in (None, ""):
        # Allow direct execution from a source checkout without PYTHONPATH.
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    raise SystemExit(main())
