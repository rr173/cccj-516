# artifact_service.py -- Cross-process build views, releases and retention GC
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

"""Coordinated lifecycle for a SHA-1 Reftable bare artifact repository.

The module provides three cooperating roles on one Linux host:

* Build processes open a long-lived :class:`ReadView`.  Opening a view takes
  a stable branch/commit snapshot and records the complete reachable object
  closure in a crash-visible lease.
* Release processes use :meth:`ArtifactRepository.publish` (or
  :func:`publish_release`) to import the new Git objects, verify the complete
  new history and tree/files, and perform a compare-and-swap branch update in
  the Reftable store.
* The object-library collector uses :meth:`ArtifactRepository.gc` (or
  :func:`collect_garbage`) to rewrite the object database into one pack that
  contains exactly the objects reachable from current branches and live view
  leases.  Objects in an old pack which are shared with retained objects are
  rewritten rather than left behind.

All coordination state lives under ``<repo>/.artifact-service/`` and uses
POSIX ``flock`` locks.  Locks are released by the kernel when a process exits
or is killed, while atomic JSON/file renames make partial writes harmless.
"""

from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import time
import uuid
from contextlib import contextmanager, suppress
from io import BytesIO
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterable, Iterator, Sequence

from dulwich.object_format import SHA1
from dulwich.object_store import DiskObjectStore, tree_lookup_path
from dulwich.objects import Blob, Commit, ShaFile, Tag, Tree
from dulwich.pack import (
    UnpackedObject,
    write_pack_data,
    write_pack_index_v2,
)
from dulwich.refs import Ref, check_ref_format
from dulwich.reftable import (
    REF_VALUE_PEELED,
    REF_VALUE_REF,
    REF_VALUE_SYMREF,
    ReftableRefsContainer,
)
from dulwich.repo import Repo

__all__ = [
    "ArtifactRepository",
    "ArtifactServiceError",
    "BranchMoveReceipt",
    "BranchSnapshot",
    "FileEntry",
    "GCReport",
    "ObjectClosureError",
    "PublishReceipt",
    "ReadView",
    "RefCASConflict",
    "RepositoryNotReftable",
    "ServiceBusyError",
    "ViewInfo",
    "ViewObjectNotPinned",
    "ArtifactStore",
    "ArtifactService",
    "BuildView",
    "ReleaseService",
    "ObjectLibraryCollector",
    "attach_read_view",
    "close_read_view",
    "collect_garbage",
    "create_repository",
    "garbage_collect",
    "list_read_views",
    "main",
    "open_build_view",
    "open_read_view",
    "publish_release",
    "release_artifact",
    "run_object_collection",
    "switch_branch",
    "move_branch_to_commit",
]

SERVICE_DIRNAME = ".artifact-service"
VIEWS_DIRNAME = "views"
LOCKS_DIRNAME = "locks"
GC_RUNS_DIRNAME = "gc-runs"
RECEIPTS_DIRNAME = "receipts"

MUTATION_LOCK = "mutation.lock"
REGISTRY_LOCK = "registry.lock"
GC_LOCK = "gc.lock"

BRANCH_PREFIX = "refs/heads/"
ZERO_OID = "0" * 40
_HEX_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_LOOSE_HEX_RE = re.compile(r"^[0-9a-f]{38}$")
_GITLINK_MODE = 0o160000


class ArtifactServiceError(Exception):
    """Base class for all artifact-service failures."""


class RepositoryNotReftable(ArtifactServiceError):
    """The opened repository does not use the Reftable ref backend."""


class RefCASConflict(ArtifactServiceError):
    """A branch no longer matches the publisher's expected old commit."""

    def __init__(self, branch: str, expected: str | None, current: str | None):
        self.branch = branch
        self.expected = expected
        self.current = current
        super().__init__(
            f"branch {branch!r} no longer matches expected {expected!r}; "
            f"current is {current!r}"
        )


class ObjectClosureError(ArtifactServiceError):
    """A commit history, tree or file is not completely readable."""

    def __init__(self, message: str, missing: Sequence[str] = ()):
        self.missing = tuple(missing)
        super().__init__(message)


class PublishError(ArtifactServiceError):
    """A release could not be validated or committed."""


class ViewObjectNotPinned(ArtifactServiceError):
    """A requested object is outside the immutable view closure."""


class ServiceBusyError(ArtifactServiceError):
    """A required coordination lock could not be acquired."""


@dataclasses.dataclass(frozen=True)
class BranchSnapshot:
    """Branch and HEAD refs materialized at one instant."""

    branches: dict[str, str]
    refs: dict[str, str]
    head_branch: str | None
    head_commit: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "branches": dict(self.branches),
            "refs": dict(self.refs),
            "head_branch": self.head_branch,
            "head_commit": self.head_commit,
        }


@dataclasses.dataclass(frozen=True)
class FileEntry:
    """One regular file, symlink or gitlink in a tree."""

    path: str
    mode: int
    oid: str
    size: int | None = None

    @property
    def is_directory(self) -> bool:
        return stat.S_ISDIR(self.mode)

    @property
    def is_gitlink(self) -> bool:
        return self.mode == _GITLINK_MODE


@dataclasses.dataclass(frozen=True)
class PublishReceipt:
    """Durable result of a successful compare-and-swap release."""

    receipt_id: str
    repo: str
    branch: str
    ref: str
    expected_old: str | None
    previous_commit: str | None
    commit: str
    objects_ingested: int
    object_source: str
    object_count_verified: int
    confirmed_at: str

    @property
    def success(self) -> bool:
        return True

    @property
    def ok(self) -> bool:
        return True

    def to_dict(self) -> dict[str, Any]:
        data = dataclasses.asdict(self)
        data["success"] = True
        data["ok"] = True
        return data


@dataclasses.dataclass(frozen=True)
class BranchMoveReceipt:
    """Result of moving a branch to an already-present commit."""

    receipt_id: str
    repo: str
    branch: str
    ref: str
    expected_old: str | None
    previous_commit: str | None
    commit: str
    object_count_verified: int
    confirmed_at: str

    @property
    def success(self) -> bool:
        return True

    def to_dict(self) -> dict[str, Any]:
        data = dataclasses.asdict(self)
        data["success"] = True
        return data


@dataclasses.dataclass(frozen=True)
class ViewInfo:
    """Public metadata for a persisted read view."""

    view_id: str
    repo: str
    pid: int
    created_at: str
    head_branch: str | None
    head_commit: str | None
    branches: dict[str, str]
    object_count: int
    live: bool

    @property
    def id(self) -> str:
        return self.view_id

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class GCReport:
    """Result of one object-library collection run."""

    run_id: str
    repo: str
    started_at: str
    finished_at: str
    attempts: int
    protected_object_count: int
    retained_pack: str | None
    deleted_loose_objects: int
    deleted_packs: tuple[str, ...]
    removed_files: int
    bytes_reclaimed: int
    stale_views_reaped: tuple[str, ...]
    garbage_object_count: int = 0
    stable: bool = True

    @property
    def id(self) -> str:
        return self.run_id

    @property
    def success(self) -> bool:
        return self.stable

    @property
    def freed_bytes(self) -> int:
        return self.bytes_reclaimed

    @property
    def reclaimed_bytes(self) -> int:
        return self.bytes_reclaimed

    @property
    def pruned_objects(self) -> int:
        return self.garbage_object_count

    def to_dict(self) -> dict[str, Any]:
        data = dataclasses.asdict(self)
        data["deleted_packs"] = list(self.deleted_packs)
        data["stale_views_reaped"] = list(self.stale_views_reaped)
        data["success"] = self.stable
        data["freed_bytes"] = self.bytes_reclaimed
        return data


@dataclasses.dataclass
class _CandidatePack:
    name: str
    checksum: bytes
    path: Path
    object_count: int


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


def normalize_oid(value: str | bytes | bytearray | None, *, what: str = "object id") -> str:
    """Normalize a 40-hex SHA-1 or 20 raw bytes to lower-case hex."""

    if value is None:
        raise ValueError(f"{what} is required")
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        if len(raw) == 40:
            text = raw.decode("ascii")
        elif len(raw) == 20:
            text = raw.hex()
        else:
            raise ValueError(f"invalid SHA-1 {what}: {value!r}")
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise TypeError(f"unsupported {what} type: {type(value)!r}")
    if not _HEX_RE.fullmatch(text):
        raise ValueError(f"invalid SHA-1 {what}: {value!r}")
    return text.lower()


def normalize_branch(value: str | bytes) -> tuple[str, str]:
    """Return ``(short_branch_name, refs/heads/...)`` for a branch argument."""

    if isinstance(value, (bytes, bytearray)):
        text = bytes(value).decode("utf-8", "surrogateescape")
    else:
        text = str(value)
    text = text.strip()
    if text.startswith(BRANCH_PREFIX):
        short = text[len(BRANCH_PREFIX) :]
    elif text.startswith("refs/"):
        raise ValueError("only ordinary branches under refs/heads/ are supported")
    else:
        short = text
    if not short or short in (".", "..") or "\x00" in short:
        raise ValueError(f"invalid branch name: {value!r}")
    refname = BRANCH_PREFIX + short
    if not check_ref_format(Ref(refname.encode("utf-8", "surrogateescape"))):
        raise ValueError(f"invalid Git branch name: {value!r}")
    return short, refname


def fsync_directory(path: str | os.PathLike[str]) -> None:
    """Fsync a directory so renames and unlinks are durable."""

    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(os.fspath(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(
    path: str | os.PathLike[str],
    data: bytes,
    *,
    mode: int = 0o644,
    fsync: bool = True,
) -> None:
    """Write ``data`` to a temporary file and atomically replace ``path``."""

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=target.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            if fsync:
                os.fsync(handle.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, target)
        if fsync:
            with suppress(OSError):
                fsync_directory(target.parent)
    except BaseException:
        with suppress(FileNotFoundError):
            temporary.unlink()
        raise


def atomic_write_json(path: str | os.PathLike[str], value: Any, *, mode: int = 0o644) -> None:
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    atomic_write_bytes(path, data, mode=mode)


@contextmanager
def file_lock(
    path: str | os.PathLike[str],
    *,
    exclusive: bool = True,
    timeout: float | None = None,
) -> Iterator[int]:
    """Acquire an advisory ``flock`` lock, releasing it on exit/kill."""

    lock_path = Path(path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
    flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
    try:
        if deadline is None:
            fcntl.flock(fd, flags)
        else:
            while True:
                try:
                    fcntl.flock(fd, flags | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ServiceBusyError(f"timed out waiting for lock {lock_path}") from None
                    time.sleep(0.01)
        yield fd
    finally:
        with suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def collect_closure(
    object_store: Any,
    roots: Iterable[str | bytes],
    *,
    verify: bool = False,
) -> set[str]:
    """Collect the complete SHA-1 closure of commits, trees, tags and blobs."""

    seen: set[str] = set()
    stack: list[str] = [normalize_oid(root) for root in roots if root is not None]
    missing: list[str] = []

    while stack:
        oid = stack.pop()
        if oid in seen:
            continue
        try:
            obj = object_store[oid.encode("ascii")]
        except KeyError:
            missing.append(oid)
            continue
        except Exception as exc:  # Corrupt/pack errors are closure failures.
            raise ObjectClosureError(f"cannot read object {oid}: {exc}", [oid]) from exc

        seen.add(oid)
        if verify and hasattr(obj, "check"):
            try:
                obj.check()
            except Exception as exc:
                raise ObjectClosureError(f"object {oid} is invalid: {exc}", [oid]) from exc

        if isinstance(obj, Commit):
            for parent in obj.parents:
                stack.append(normalize_oid(parent))
            if obj.tree is not None:
                stack.append(normalize_oid(obj.tree))
        elif isinstance(obj, Tag):
            try:
                _object_class, tagged = obj.object
            except Exception as exc:
                raise ObjectClosureError(f"tag {oid} is invalid: {exc}", [oid]) from exc
            stack.append(normalize_oid(tagged))
        elif isinstance(obj, Tree):
            for mode, _name, child_oid in obj.iteritems():
                if child_oid is not None:
                    stack.append(normalize_oid(child_oid))
        # Blob objects are leaves.  Any unknown object type is still recorded
        # and therefore preserved by GC.

    if missing:
        unique_missing = sorted(set(missing))
        raise ObjectClosureError(
            "the requested history is incomplete; missing objects: "
            + ", ".join(unique_missing[:20]),
            unique_missing,
        )
    return seen


def _iter_loose_object_files(objects_dir: Path) -> Iterator[tuple[str, Path, int]]:
    if not objects_dir.is_dir():
        return
    for subdir in sorted(objects_dir.iterdir()):
        if not subdir.is_dir() or not re.fullmatch(r"[0-9a-f]{2}", subdir.name):
            continue
        try:
            names = list(subdir.iterdir())
        except FileNotFoundError:
            continue
        for path in names:
            if not path.is_file():
                continue
            if not _LOOSE_HEX_RE.fullmatch(path.name):
                continue
            oid = (subdir.name + path.name).lower()
            try:
                size = path.stat().st_size
            except FileNotFoundError:
                continue
            yield oid, path, size


def _pack_sidecars(pack_path: Path) -> list[Path]:
    """Return a pack file and all matching index/bitmap/reverse-index files."""

    if pack_path.suffix != ".pack":
        return []
    base = pack_path.with_suffix("")
    result = [pack_path]
    for suffix in (".idx", ".bitmap", ".rev", ".promisor", ".mtimes", ".keep"):
        candidate = Path(str(base) + suffix)
        if candidate.exists():
            result.append(candidate)
    return result


class ReadView:
    """An immutable-at-open build snapshot with a cross-process pin lease.

    Instances are normally created by :meth:`ArtifactRepository.open_view`
    or :func:`open_read_view`.  Keep the object alive for the lifetime of the
    build task and call :meth:`close` when finished.  The lease's ``flock``
    is held by this process; if the process is killed the kernel releases it
    and a later GC can reclaim the stale lease.
    """

    def __init__(
        self,
        service: ArtifactRepository,
        lease: dict[str, Any],
        lease_path: Path,
        live_path: Path | None,
        live_fd: int | None,
        *,
        owns_service: bool = False,
    ) -> None:
        self._service = service
        self._lease = lease
        self._lease_path = lease_path
        self._live_path = live_path
        self._live_fd = live_fd
        self._owns_service = owns_service
        self._closed = False

    @property
    def view_id(self) -> str:
        return str(self._lease["id"])

    @property
    def id(self) -> str:
        return self.view_id

    @property
    def branches(self) -> dict[str, str]:
        """Branch short names to commit IDs as they were at view opening."""

        return dict(self._lease.get("branches", {}))

    @property
    def refs(self) -> dict[str, str]:
        return dict(self._lease.get("refs", {}))

    @property
    def head_branch(self) -> str | None:
        return self._lease.get("head_branch")

    @property
    def head_commit(self) -> str | None:
        return self._lease.get("head_commit")

    @property
    def created_at(self) -> str:
        return str(self._lease.get("created_at", ""))

    @property
    def object_ids(self) -> frozenset[str]:
        return frozenset(self._lease.get("objects", []))

    @property
    def lease_path(self) -> Path:
        return self._lease_path

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def repo(self) -> Repo:
        """The Dulwich repository used for reads."""

        return self._service.repo

    @property
    def object_store(self) -> Any:
        return self._service.repo.object_store

    def to_info(self, *, live: bool = True) -> ViewInfo:
        return ViewInfo(
            view_id=self.view_id,
            repo=str(self._service.root),
            pid=int(self._lease.get("pid", os.getpid())),
            created_at=self.created_at,
            head_branch=self.head_branch,
            head_commit=self.head_commit,
            branches=self.branches,
            object_count=len(self.object_ids),
            live=live,
        )

    def resolve_commit_id(
        self,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
    ) -> str:
        """Resolve a branch name, ``HEAD`` or pinned commit id."""

        if self._closed:
            raise ArtifactServiceError(f"read view {self.view_id} is closed")
        pinned = self.object_ids
        if commit is not None:
            oid = normalize_oid(commit, what="commit")
            if oid not in pinned:
                raise ViewObjectNotPinned(
                    f"commit {oid} is not protected by view {self.view_id}"
                )
            return oid

        if ref is None:
            ref = self.head_branch or "HEAD"
        if isinstance(ref, (bytes, bytearray)):
            ref_text = bytes(ref).decode("utf-8", "surrogateescape")
        else:
            ref_text = str(ref)

        if _HEX_RE.fullmatch(ref_text.strip()):
            oid = ref_text.strip().lower()
            if oid not in pinned:
                raise ViewObjectNotPinned(
                    f"commit {oid} is not protected by view {self.view_id}"
                )
            return oid

        key = ref_text
        if key.startswith(BRANCH_PREFIX):
            key = key[len(BRANCH_PREFIX) :]
        if key == "HEAD":
            oid = self.head_commit
            if oid is None:
                raise KeyError("HEAD does not resolve to a branch in this view")
        else:
            oid = self.branches.get(key)
            if oid is None:
                raise KeyError(f"branch {ref_text!r} was not present when view opened")
        oid = normalize_oid(oid)
        if oid not in pinned:
            raise ViewObjectNotPinned(
                f"branch {key!r} commit {oid} is not in the view closure"
            )
        return oid

    def get_commit(
        self,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
    ) -> Commit:
        """Return a Dulwich :class:`~dulwich.objects.Commit`."""

        oid = self.resolve_commit_id(ref, commit=commit)
        obj = self.object_store[oid.encode("ascii")]
        if not isinstance(obj, Commit):
            raise ArtifactServiceError(f"{oid} is {obj.type_name!r}, not a commit")
        return obj

    def iter_commits(
        self,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
    ) -> Iterator[Commit]:
        """Yield all commits reachable from the selected snapshot root."""

        root = self.resolve_commit_id(ref, commit=commit)
        seen: set[str] = set()
        stack = [root]
        while stack:
            oid = stack.pop()
            if oid in seen:
                continue
            seen.add(oid)
            obj = self.object_store[oid.encode("ascii")]
            if not isinstance(obj, Commit):
                continue
            yield obj
            for parent in obj.parents:
                stack.append(normalize_oid(parent))

    def get_tree(self, tree_id: str | bytes) -> Tree:
        """Return a Dulwich :class:`~dulwich.objects.Tree` by id."""

        oid = normalize_oid(tree_id, what="tree")
        obj = self.object_store[oid.encode("ascii")]
        if not isinstance(obj, Tree):
            raise ArtifactServiceError(f"{oid} is {obj.type_name!r}, not a tree")
        return obj

    def list_files(
        self,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
        include_size: bool = False,
    ) -> list[FileEntry]:
        """List every file in the selected commit's root tree."""

        commit_obj = self.get_commit(ref, commit=commit)
        root_tree = normalize_oid(commit_obj.tree, what="tree")
        entries: list[FileEntry] = []

        def walk(tree_oid: str, prefix: bytes) -> None:
            tree = self.get_tree(tree_oid)
            for mode, name, child_oid in tree.iteritems():
                if child_oid is None:
                    continue
                path_bytes = prefix + name
                path = os.fsdecode(path_bytes)
                oid = normalize_oid(child_oid)
                if stat.S_ISDIR(mode):
                    walk(oid, path_bytes + b"/")
                else:
                    size: int | None = None
                    if include_size and mode != _GITLINK_MODE:
                        try:
                            child = self.object_store[oid.encode("ascii")]
                            if isinstance(child, Blob):
                                size = len(child.data)
                        except KeyError:
                            pass
                    entries.append(FileEntry(path=path, mode=int(mode), oid=oid, size=size))

        walk(root_tree, b"")
        entries.sort(key=lambda entry: entry.path)
        return entries

    def read_file(
        self,
        path: str | bytes,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
    ) -> bytes:
        """Read a file from the immutable snapshot.

        ``ref`` selects a branch name captured at opening; ``commit`` may be a
        pinned commit id.  The default is the view's HEAD branch.
        """

        commit_obj = self.get_commit(ref, commit=commit)
        if isinstance(path, str):
            path_bytes = os.fsencode(path)
        else:
            path_bytes = bytes(path)
        if not path_bytes or b"\x00" in path_bytes:
            raise ValueError("invalid file path")
        parts = [part for part in path_bytes.split(b"/") if part]
        if any(part in (b".", b"..") for part in parts):
            raise ValueError("file paths must not contain . or .. components")
        relative_path = b"/".join(parts)

        mode, blob_oid = tree_lookup_path(
            self.object_store.__getitem__,
            commit_obj.tree,
            relative_path,
        )
        oid = normalize_oid(blob_oid)
        if oid not in self.object_ids:
            # The tree lookup found an object outside the recorded closure;
            # this should be impossible because closure traversal includes it.
            raise ViewObjectNotPinned(f"file {path!r} resolves to unpinned object {oid}")
        obj = self.object_store[oid.encode("ascii")]
        if not isinstance(obj, Blob):
            raise ArtifactServiceError(
                f"path {path!r} points to {obj.type_name!r} ({oid}), not a blob"
            )
        return obj.data

    def read_text(
        self,
        path: str | bytes,
        ref: str | bytes | None = None,
        *,
        commit: str | bytes | None = None,
        encoding: str = "utf-8",
        errors: str = "strict",
    ) -> str:
        return self.read_file(path, ref=ref, commit=commit).decode(encoding, errors)

    def close(self) -> None:
        """Release the view lock and remove its lease file."""

        if self._closed:
            return
        self._closed = True
        if self._live_fd is not None:
            with suppress(OSError):
                fcntl.flock(self._live_fd, fcntl.LOCK_UN)
            with suppress(OSError):
                os.close(self._live_fd)
            self._live_fd = None
        if self._live_path is not None:
            with suppress(FileNotFoundError):
                self._live_path.unlink()
        with suppress(FileNotFoundError):
            self._lease_path.unlink()
        if self._owns_service:
            self._service.close()

    def __enter__(self) -> ReadView:
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<ReadView {self.view_id} branches={list(self.branches)!r}>"


class ArtifactRepository:
    """Open a Reftable bare repository and coordinate its lifecycle."""

    def __init__(self, path: str | os.PathLike[str], *, lock_timeout: float | None = None):
        self.root = Path(os.fspath(path)).resolve()
        if not (self.root / "objects").is_dir():
            raise NotAGitBareRepositoryError(f"not a bare Git object repository: {self.root}")
        self.state_dir = self.root / SERVICE_DIRNAME
        self.views_dir = self.state_dir / VIEWS_DIRNAME
        self.locks_dir = self.state_dir / LOCKS_DIRNAME
        self.gc_runs_dir = self.state_dir / GC_RUNS_DIRNAME
        self.receipts_dir = self.state_dir / RECEIPTS_DIRNAME
        for directory in (
            self.state_dir,
            self.views_dir,
            self.locks_dir,
            self.gc_runs_dir,
            self.receipts_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self.lock_timeout = lock_timeout
        self._repo: Repo | None = None
        self._closed = False

    @property
    def repo(self) -> Repo:
        if self._closed:
            raise ArtifactServiceError("ArtifactRepository is closed")
        if self._repo is None:
            # This service only operates on bare artifact repositories; passing
            # bare=True also lets a Reftable-only directory without a legacy
            # refs/ directory be opened reliably.
            repo = Repo(str(self.root), bare=True)
            if not isinstance(repo.refs, ReftableRefsContainer):
                repo.close()
                raise RepositoryNotReftable(
                    f"{self.root} is not configured with extensions.refStorage=reftable"
                )
            # Process-kill safety is primarily provided by atomic renames;
            # requesting object-file fsync also makes ordinary writes durable.
            with suppress(Exception):
                repo.object_store.fsync_object_files = True  # type: ignore[attr-defined]
            self._repo = repo
        return self._repo

    @property
    def object_store(self) -> Any:
        return self.repo.object_store

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._repo is not None:
            with suppress(Exception):
                self._repo.close()
            self._repo = None

    def __enter__(self) -> ArtifactRepository:
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def lock(
        self,
        name: str,
        *,
        exclusive: bool = True,
        timeout: float | None = None,
    ) -> Any:
        return file_lock(
            self.locks_dir / name,
            exclusive=exclusive,
            timeout=self.lock_timeout if timeout is None else timeout,
        )

    # ------------------------------------------------------------------
    # Repository inspection and initialization
    # ------------------------------------------------------------------

    @classmethod
    def create(cls, path: str | os.PathLike[str], branch: str = "main") -> ArtifactRepository:
        """Create a new SHA-1 bare repository using Dulwich's Reftable backend."""

        root = Path(os.fspath(path))
        root.mkdir(parents=True, exist_ok=True)
        _, refname = normalize_branch(branch)

        objects_dir = root / "objects"
        # DiskObjectStore.init creates objects/, objects/info and objects/pack.
        from dulwich.object_store import DiskObjectStore

        DiskObjectStore.init(str(objects_dir))
        for directory in ("refs", "hooks", "info", "branches"):
            (root / directory).mkdir(parents=True, exist_ok=True)

        config_path = root / "config"
        if not config_path.exists():
            config_path.write_text(
                "[core]\n"
                "\trepositoryformatversion = 1\n"
                "\tbare = true\n"
                "\tfilemode = true\n"
                "[extensions]\n"
                "\trefStorage = reftable\n",
                encoding="utf-8",
            )
            with suppress(OSError):
                fsync_directory(root)

        # Create the Reftable directory and the symbolic HEAD record.
        refs_container = ReftableRefsContainer(str(root))
        refs_container.set_symbolic_ref(b"HEAD", refname.encode("ascii"))
        # A conventional HEAD file helps non-Reftable-aware tooling identify
        # the default branch; Dulwich itself uses the Reftable HEAD record.
        with suppress(OSError):
            (root / "HEAD").write_text(f"ref: {refname}\n", encoding="ascii")

        service = cls(root)
        return service

    def snapshot_refs(self) -> BranchSnapshot:
        """Read a stable materialized snapshot of all Reftable refs."""

        transaction = self.repo.refs.read_transaction()
        try:
            snapshot = transaction.snapshot()
            branches: dict[str, str] = {}
            refs: dict[str, str] = {}
            head_target: str | None = None
            head_direct: str | None = None

            for ref, record in snapshot.items():
                name = bytes(ref).decode("utf-8", "surrogateescape")
                value_type, value = record
                if value_type == REF_VALUE_SYMREF:
                    target = bytes(value).decode("utf-8", "surrogateescape")
                    refs[name] = "ref: " + target
                    if name == "HEAD":
                        head_target = target
                else:
                    oid = bytes(value[:40]).decode("ascii").lower()
                    refs[name] = oid
                    if name.startswith(BRANCH_PREFIX):
                        branches[name[len(BRANCH_PREFIX) :]] = oid
                    if name == "HEAD":
                        head_direct = oid
        finally:
            transaction.close()

        head_branch: str | None = None
        head_commit = head_direct
        if head_target is not None:
            if head_target.startswith(BRANCH_PREFIX):
                head_branch = head_target[len(BRANCH_PREFIX) :]
                head_commit = branches.get(head_branch) or refs.get(head_target)
            else:
                head_commit = refs.get(head_target)

        return BranchSnapshot(
            branches=dict(sorted(branches.items())),
            refs=dict(sorted(refs.items())),
            head_branch=head_branch,
            head_commit=head_commit,
        )

    def list_branches(self) -> dict[str, str]:
        return self.snapshot_refs().branches

    def verify_closure(self, commit_id: str | bytes) -> set[str]:
        oid = normalize_oid(commit_id, what="commit")
        return collect_closure(self.object_store, [oid], verify=True)

    # ------------------------------------------------------------------
    # Build read views
    # ------------------------------------------------------------------

    def open_view(self) -> ReadView:
        """Open a persistent build view pinned to the current branches."""

        self._repo  # trigger backend validation
        view_id = uuid.uuid4().hex
        lease_path = self.views_dir / f"{view_id}.json"
        live_path = self.views_dir / f"{view_id}.live"

        live_fd = os.open(live_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            fcntl.flock(live_fd, fcntl.LOCK_EX)
            with self.lock(REGISTRY_LOCK):
                snapshot = self.snapshot_refs()
                roots = list(snapshot.branches.values())
                if snapshot.head_commit and snapshot.head_commit not in roots:
                    roots.append(snapshot.head_commit)
                closure = collect_closure(self.object_store, roots, verify=True) if roots else set()
                lease: dict[str, Any] = {
                    "format": 1,
                    "id": view_id,
                    "pid": os.getpid(),
                    "created_at": _now_iso(),
                    "repo": str(self.root),
                    "head_branch": snapshot.head_branch,
                    "head_commit": snapshot.head_commit,
                    "branches": snapshot.branches,
                    "refs": snapshot.refs,
                    "roots": sorted(set(roots)),
                    "objects": sorted(closure),
                }
                atomic_write_json(lease_path, lease, mode=0o644)
        except BaseException:
            with suppress(OSError):
                fcntl.flock(live_fd, fcntl.LOCK_UN)
            with suppress(OSError):
                os.close(live_fd)
            with suppress(FileNotFoundError):
                live_path.unlink()
            with suppress(FileNotFoundError):
                lease_path.unlink()
            raise

        return ReadView(
            self,
            lease,
            lease_path,
            live_path,
            live_fd,
            owns_service=False,
        )

    def list_read_views(self, *, reap_stale: bool = True) -> list[ViewInfo]:
        """List live views and optionally remove leases whose lock is gone."""

        leases = self._active_leases(reap=reap_stale)
        result: list[ViewInfo] = []
        for lease in leases:
            result.append(
                ViewInfo(
                    view_id=str(lease["id"]),
                    repo=str(self.root),
                    pid=int(lease.get("pid", 0)),
                    created_at=str(lease.get("created_at", "")),
                    head_branch=lease.get("head_branch"),
                    head_commit=lease.get("head_commit"),
                    branches=dict(lease.get("branches", {})),
                    object_count=len(lease.get("objects", [])),
                    live=True,
                )
            )
        return sorted(result, key=lambda info: info.created_at)

    def close_read_view(self, view_id: str) -> bool:
        """Remove a lease by id.

        This is intended for administrative/controller use.  A normal build
        process should call :meth:`ReadView.close` so its held ``flock`` is
        released immediately.
        """

        lease_path = self.views_dir / f"{view_id}.json"
        live_path = self.views_dir / f"{view_id}.live"
        existed = lease_path.exists()
        with suppress(FileNotFoundError):
            lease_path.unlink()
        with suppress(FileNotFoundError):
            live_path.unlink()
        return existed

    def attach_read_view(self, view_id: str) -> ReadView:
        """Attach to an existing lease for read-only access in this process.

        The returned view does not own the original process's live lock and
        :meth:`ReadView.close` only closes this attached handle; it does not
        delete the lease.  The lease remains protected until the owning build
        view closes or its process dies and GC reaps the stale lock.
        """

        lease_path = self.views_dir / f"{view_id}.json"
        lease = json.loads(lease_path.read_text(encoding="utf-8"))
        return ReadView(
            self,
            lease,
            lease_path,
            None,
            None,
            owns_service=False,
        )

    def _active_leases(self, *, reap: bool = True) -> list[dict[str, Any]]:
        leases: list[dict[str, Any]] = []
        if not self.views_dir.exists():
            return leases
        for lease_path in sorted(self.views_dir.glob("*.json")):
            try:
                lease = json.loads(lease_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise ArtifactServiceError(f"invalid read-view lease {lease_path}: {exc}") from exc
            view_id = str(lease.get("id") or lease_path.stem)
            live_path = self.views_dir / f"{view_id}.live"
            live_fd = os.open(live_path, os.O_RDWR | os.O_CREAT, 0o644)
            stale = False
            try:
                try:
                    fcntl.flock(live_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    stale = False
                else:
                    stale = True
                if stale and reap:
                    with suppress(FileNotFoundError):
                        lease_path.unlink()
                    with suppress(FileNotFoundError):
                        live_path.unlink()
                elif not stale:
                    leases.append(lease)
            finally:
                with suppress(OSError):
                    fcntl.flock(live_fd, fcntl.LOCK_UN)
                with suppress(OSError):
                    os.close(live_fd)
        return leases

    # ------------------------------------------------------------------
    # Object ingestion
    # ------------------------------------------------------------------

    def _ingest_objects(self, source: Any, new_commit: str | None) -> tuple[int, str]:
        if source is None:
            return 0, "already-present"
        if hasattr(source, "store_objects") and hasattr(source, "pack_data"):
            count = len(source.pack_data) if source.pack_data is not None else 0
            source.store_objects(self.object_store)
            return count, "bundle-object"
        if isinstance(source, ShaFile):
            self.object_store.add_object(source)
            return 1, "dulwich-object"
        if isinstance(source, dict):
            # Mapping oid -> (type_num, raw_payload) or a ShaFile.
            count = 0
            for key, value in source.items():
                if isinstance(value, ShaFile):
                    obj = value
                elif isinstance(value, tuple) and len(value) == 2:
                    type_num, payload = value
                    obj = self._object_from_parts(key, type_num, payload)
                else:
                    raise TypeError(f"unsupported object mapping value for {key!r}")
                self.object_store.add_object(obj)
                count += 1
            return count, "object-mapping"
        if isinstance(source, (str, os.PathLike)):
            return self._ingest_path(Path(os.fspath(source)), new_commit)
        if isinstance(source, (bytes, bytearray)):
            data = bytes(source)
            return self._import_pack_stream(BytesIO(data)), "pack-bytes"
        if hasattr(source, "read"):
            return self._ingest_file_like(source), "pack-stream"
        if isinstance(source, Iterable):
            return self._ingest_iterable(source), "object-iterable"
        raise TypeError(f"unsupported new-object source: {type(source)!r}")

    @staticmethod
    def _object_from_parts(oid: Any, type_value: Any, payload: bytes) -> ShaFile:
        oid_hex = normalize_oid(oid, what="object id")
        if isinstance(type_value, str):
            type_name = type_value.encode("ascii")
        elif isinstance(type_value, (bytes, bytearray)):
            type_name = bytes(type_value)
        else:
            type_name = None
            type_num = int(type_value)
        if type_name is not None:
            from dulwich.objects import object_class

            cls = object_class(type_name)
            if cls is None:
                raise PublishError(f"unsupported Git object type {type_name!r}")
            type_num = cls.type_num
        return ShaFile.from_raw_string(
            int(type_num),
            bytes(payload),
            verify_sha=oid_hex.encode("ascii"),
        )

    def _ingest_iterable(self, items: Iterable[Any]) -> int:
        count = 0
        for item in items:
            if isinstance(item, ShaFile):
                obj = item
            elif isinstance(item, (bytes, bytearray)):
                # A complete zlib-compressed loose Git object file.
                obj = ShaFile.from_file(BytesIO(bytes(item)))
            elif isinstance(item, (str, os.PathLike)):
                count += self._ingest_path(Path(os.fspath(item)), None)[0]
                continue
            elif isinstance(item, tuple) and 2 <= len(item) <= 3:
                if len(item) == 3:
                    oid, type_value, payload = item
                    obj = self._object_from_parts(oid, type_value, payload)
                else:
                    # (oid, ShaFile)
                    oid, obj = item
                    if isinstance(obj, ShaFile) and normalize_oid(oid) != obj.id.decode():
                        raise PublishError("tuple object id does not match ShaFile id")
            elif isinstance(item, dict):
                if "id" in item and "type" in item and "data" in item:
                    obj = self._object_from_parts(item["id"], item["type"], item["data"])
                else:
                    raise TypeError(f"unsupported object dictionary: {item!r}")
            else:
                raise TypeError(f"unsupported object item: {type(item)!r}")
            self.object_store.add_object(obj)
            count += 1
        return count

    def _ingest_file_like(self, stream: BinaryIO) -> int:
        # A seekable bundle is recognized by its header; otherwise treat the
        # stream as a standard Git pack.
        if hasattr(stream, "seekable") and stream.seekable():
            position = stream.tell()
            header = stream.readline()
            stream.seek(position)
            if header in (b"# v2 git bundle\n", b"# v3 git bundle\n"):
                return self._import_bundle_stream(stream)
        return self._import_pack_stream(stream)

    def _import_pack_stream(self, stream: BinaryIO) -> int:
        store = self.object_store
        pack_file, commit, abort = store.add_pack()
        try:
            shutil.copyfileobj(stream, pack_file, length=1024 * 1024)
            pack_file.flush()
            pack = commit()
        except BaseException:
            with suppress(Exception):
                abort()
            raise
        return 0 if pack is None else len(pack)

    def _import_bundle_stream(self, stream: BinaryIO) -> int:
        from dulwich.bundle import read_bundle

        bundle = read_bundle(stream)
        try:
            count = len(bundle.pack_data) if bundle.pack_data is not None else 0
            bundle.store_objects(self.object_store)
            return count
        finally:
            bundle.close()

    def _ingest_path(self, path: Path, new_commit: str | None) -> tuple[int, str]:
        if not path.exists():
            raise FileNotFoundError(f"new object source does not exist: {path}")

        if path.is_file():
            with path.open("rb") as handle:
                header = handle.read(32)
            if header.startswith(b"# v2 git bundle") or header.startswith(b"# v3 git bundle"):
                with path.open("rb") as handle:
                    return self._import_bundle_stream(handle), "bundle"
            if header.startswith(b"PACK") or path.suffix == ".pack":
                with path.open("rb") as handle:
                    return self._import_pack_stream(handle), "pack"
            # A single zlib-compressed loose Git object.
            obj = ShaFile.from_path(str(path))
            self.object_store.add_object(obj)
            return 1, "loose-object"

        if path.is_dir():
            # A directory that directly contains pack/bundle files (for example
            # an uploaded staging directory or an objects/pack directory).
            direct_packs = sorted(p for p in path.glob("*.pack") if p.is_file())
            direct_bundles = sorted(p for p in path.glob("*.bundle") if p.is_file())
            if direct_packs or direct_bundles:
                count = 0
                for bundle_path in direct_bundles:
                    with bundle_path.open("rb") as handle:
                        count += self._import_bundle_stream(handle)
                for pack_path in direct_packs:
                    with pack_path.open("rb") as handle:
                        count += self._import_pack_stream(handle)
                return count, "pack-directory"

            # A source Git repository or an object database directory.
            object_dir = path / "objects" if (path / "objects").is_dir() else path
            is_git_repo = (path / "HEAD").exists() or (path / "config").exists()
            source_repo: Repo | None = None
            source_store: Any
            if is_git_repo and (path / "objects").is_dir():
                try:
                    source_repo = Repo(str(path))
                    source_store = source_repo.object_store
                except Exception:
                    source_store = DiskObjectStore(str(object_dir))
            else:
                from dulwich.object_store import DiskObjectStore

                source_store = DiskObjectStore(str(object_dir))

            try:
                if new_commit is not None:
                    oid = normalize_oid(new_commit)
                    if oid.encode("ascii") in source_store or oid in source_store:
                        closure = collect_closure(source_store, [oid])
                        for closure_oid in sorted(closure):
                            source_obj = source_store[closure_oid.encode("ascii")]
                            self.object_store.add_object(source_obj)
                        return len(closure), "source-repo-closure"
                # Import every object in an object directory/source repository.
                count = 0
                for oid in source_store:
                    source_obj = source_store[oid]
                    self.object_store.add_object(source_obj)
                    count += 1
                return count, "source-object-store"
            finally:
                if source_repo is not None:
                    source_repo.close()

        # Unknown filesystem object: try a pack stream anyway.
        if path.is_file():
            with path.open("rb") as handle:
                return self._import_pack_stream(handle), "pack"
        raise PublishError(f"unsupported object source path: {path}")

    # ------------------------------------------------------------------
    # Publishing and branch movement
    # ------------------------------------------------------------------

    def _write_receipt(self, name: str, receipt: dict[str, Any]) -> None:
        atomic_write_json(self.receipts_dir / f"{name}.json", receipt, mode=0o644)

    def publish(
        self,
        branch: str | bytes,
        expected_old: str | bytes | None,
        new_commit: str | bytes,
        objects: Any = None,
        *,
        lock_timeout: float | None = None,
        write_receipt: bool = True,
    ) -> PublishReceipt:
        """Validate and atomically publish a new artifact release.

        ``objects`` may be a pack path/stream/bytes, Git bundle path, source
        repository/object directory, or an iterable of Dulwich objects /
        ``(oid, type, payload)`` triples.  ``expected_old`` is the branch
        commit observed by the publisher; the update fails with
        :class:`RefCASConflict` if the branch moved.
        """

        short_name, refname = normalize_branch(branch)
        new_oid = normalize_oid(new_commit, what="new commit")
        expected_oid = None if expected_old is None else normalize_oid(expected_old, what="expected old")
        started = _now_iso()
        receipt_id = "rel-" + uuid.uuid4().hex

        with self.lock(MUTATION_LOCK, timeout=lock_timeout):
            snapshot = self.snapshot_refs()
            current = snapshot.refs.get(refname)
            if expected_oid is not None and current != expected_oid:
                raise RefCASConflict(short_name, expected_oid, current)

            ingested, source_kind = self._ingest_objects(objects, new_oid)

            # Verify the complete new commit history and every tree/file before
            # moving the branch.  This also catches a truncated pack or a
            # supplied commit whose objects were not actually included.
            closure = collect_closure(self.object_store, [new_oid], verify=True)
            new_obj = self.object_store[new_oid.encode("ascii")]
            if not isinstance(new_obj, Commit):
                raise PublishError(f"new commit id {new_oid} is {new_obj.type_name!r}")

            # Re-check under the Reftable's own write lock immediately before
            # the compare-and-swap; our coordination lock serializes all
            # cooperating callers, while Dulwich's lock protects against any
            # other local writer.
            updated = self.repo.refs.set_if_equals(
                Ref(refname.encode("ascii")),
                expected_oid.encode("ascii") if expected_oid is not None else None,
                new_oid.encode("ascii"),
            )
            if not updated:
                current_after = self.snapshot_refs().refs.get(refname)
                raise RefCASConflict(short_name, expected_oid, current_after)

            receipt = PublishReceipt(
                receipt_id=receipt_id,
                repo=str(self.root),
                branch=short_name,
                ref=refname,
                expected_old=expected_oid,
                previous_commit=current,
                commit=new_oid,
                objects_ingested=ingested,
                object_source=source_kind,
                object_count_verified=len(closure),
                confirmed_at=_now_iso(),
            )
            if write_receipt:
                self._write_receipt(receipt_id, receipt.to_dict())
            return receipt

    def switch_branch(
        self,
        branch: str | bytes,
        commit: str | bytes,
        *,
        expected_old: str | bytes | None = None,
        lock_timeout: float | None = None,
    ) -> BranchMoveReceipt:
        """Move a branch to a commit already present in the object store.

        The entire commit closure is verified before the reference CAS.  This
        is the operation used by a publisher that re-points a branch at a
        previously unreferenced but still-local historical commit.
        """

        short_name, refname = normalize_branch(branch)
        target_oid = normalize_oid(commit, what="target commit")
        expected_oid = None if expected_old is None else normalize_oid(expected_old, what="expected old")
        receipt_id = "move-" + uuid.uuid4().hex

        with self.lock(MUTATION_LOCK, timeout=lock_timeout):
            snapshot = self.snapshot_refs()
            current = snapshot.refs.get(refname)
            if expected_oid is not None and current != expected_oid:
                raise RefCASConflict(short_name, expected_oid, current)

            closure = collect_closure(self.object_store, [target_oid], verify=True)
            target_obj = self.object_store[target_oid.encode("ascii")]
            if not isinstance(target_obj, Commit):
                raise PublishError(f"target {target_oid} is {target_obj.type_name!r}, not a commit")

            updated = self.repo.refs.set_if_equals(
                Ref(refname.encode("ascii")),
                expected_oid.encode("ascii") if expected_oid is not None else None,
                target_oid.encode("ascii"),
            )
            if not updated:
                current_after = self.snapshot_refs().refs.get(refname)
                raise RefCASConflict(short_name, expected_oid, current_after)

            receipt = BranchMoveReceipt(
                receipt_id=receipt_id,
                repo=str(self.root),
                branch=short_name,
                ref=refname,
                expected_old=expected_oid,
                previous_commit=current,
                commit=target_oid,
                object_count_verified=len(closure),
                confirmed_at=_now_iso(),
            )
            self._write_receipt(receipt_id, receipt.to_dict())
            return receipt

    # ------------------------------------------------------------------
    # Garbage collection / retention
    # ------------------------------------------------------------------

    def gc(
        self,
        *,
        max_attempts: int = 64,
        progress: Callable[[str], None] | None = None,
        lock_timeout: float | None = None,
    ) -> GCReport:
        """Collect all objects not reachable from branches or live views.

        The collector builds a replacement pack from the protected closure.
        It then takes the same mutation/registry locks used by publishers and
        view opening, re-reads the concurrent state, and retries if a release
        or view appeared while the pack was being built.  At the stable
        transition it installs the replacement and removes every other pack
        and all primary loose objects.
        """

        started = _now_iso()
        start_monotonic = time.monotonic()
        run_id = "gc-" + time.strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:12]
        run_dir = self.gc_runs_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        journal_path = run_dir / "journal.json"

        def log(phase: str, **extra: Any) -> None:
            if progress is not None:
                with suppress(Exception):
                    progress(phase)
            journal: dict[str, Any] = {"run_id": run_id, "phase": phase, "at": _now_iso()}
            journal.update(extra)
            atomic_write_json(journal_path, journal)

        # The GC singleton lock is held for the whole run.  A killed collector
        # releases it automatically; stale .gc temporary files belong only to
        # dead runs and can be removed by the next collector.
        with self.lock(GC_LOCK, timeout=lock_timeout):
            self._cleanup_gc_temporaries()
            stale_reaped: list[str] = []
            attempts = 0
            candidate: _CandidatePack | None = None
            final_protected: set[str] = set()
            deletion_stats: dict[str, Any] = {}
            garbage_object_count = 0

            while True:
                attempts += 1
                if attempts > max_attempts:
                    raise ServiceBusyError(
                        f"GC {run_id} could not reach a stable refs/views state after "
                        f"{max_attempts} attempts; retry when writers are quiescent"
                    )

                log("planning", attempt=attempts)
                with self.lock(REGISTRY_LOCK):
                    snapshot = self.snapshot_refs()
                    stale_reaped.extend(self._stale_lease_ids())
                    leases = self._active_leases(reap=True)

                    roots = list(snapshot.branches.values())
                    if snapshot.head_commit and snapshot.head_commit not in roots:
                        roots.append(snapshot.head_commit)

                    protected = collect_closure(self.object_store, roots, verify=False) if roots else set()
                    for lease in leases:
                        lease_objects = {normalize_oid(oid) for oid in lease.get("objects", [])}
                        if lease_objects:
                            # Every pinned id must still be readable.  The
                            # closure was verified when the view opened and all
                            # prior collectors honor these leases.
                            for oid in lease_objects:
                                if oid not in self.object_store:
                                    raise ObjectClosureError(
                                        f"active view {lease.get('id')} pins missing object {oid}",
                                        [oid],
                                    )
                            protected.update(lease_objects)
                        for root in lease.get("roots", []):
                            protected.update(collect_closure(self.object_store, [root]))

                log("building-pack", attempt=attempts, protected=len(protected))
                candidate = self._build_replacement_pack(protected, run_id, attempt=attempts)
                log(
                    "pack-built",
                    attempt=attempts,
                    candidate=candidate.name,
                    objects=candidate.object_count,
                )

                # Stable transition.  Lock order is mutation -> registry.
                # Publishers hold mutation for their whole validate+import+CAS
                # operation; view opening holds registry for its snapshot.
                with self.lock(MUTATION_LOCK):
                    with self.lock(REGISTRY_LOCK):
                        final_snapshot = self.snapshot_refs()
                        stale_reaped.extend(self._stale_lease_ids())
                        final_leases = self._active_leases(reap=True)
                        final_roots = list(final_snapshot.branches.values())
                        if final_snapshot.head_commit and final_snapshot.head_commit not in final_roots:
                            final_roots.append(final_snapshot.head_commit)
                        final_protected = (
                            collect_closure(self.object_store, final_roots, verify=False)
                            if final_roots
                            else set()
                        )
                        for lease in final_leases:
                            final_protected.update(
                                normalize_oid(oid) for oid in lease.get("objects", [])
                            )
                            for root in lease.get("roots", []):
                                final_protected.update(
                                    collect_closure(self.object_store, [root])
                                )

                        if final_protected != protected:
                            log(
                                "state-changed-retry",
                                attempt=attempts,
                                planned=len(protected),
                                final=len(final_protected),
                            )
                            continue

                        if not self._candidate_contains(candidate, final_protected):
                            raise ArtifactServiceError(
                                "replacement pack does not contain the complete protected closure"
                            )

                        try:
                            present_ids = {
                                normalize_oid(oid, what="stored object")
                                for oid in self.object_store
                            }
                            garbage_object_count = len(present_ids - final_protected)
                        except Exception:
                            # Byte accounting is reporting-only; deletion and
                            # verification do not depend on this enumeration.
                            garbage_object_count = 0

                        log("deleting-obsolete-objects", attempt=attempts)
                        deletion_stats = self._delete_to_candidate(candidate)
                        # Refresh this process's pack cache and prove the new
                        # canonical pack serves every protected root.
                        with suppress(Exception):
                            self.object_store._update_pack_cache()  # type: ignore[attr-defined]
                        verification_roots = final_roots + [
                            root for lease in final_leases for root in lease.get("roots", [])
                        ]
                        if verification_roots:
                            collect_closure(self.object_store, verification_roots, verify=False)
                        break

            finished = _now_iso()
            report = GCReport(
                run_id=run_id,
                repo=str(self.root),
                started_at=started,
                finished_at=finished,
                attempts=attempts,
                protected_object_count=len(final_protected),
                retained_pack=candidate.name if candidate else None,
                deleted_loose_objects=int(deletion_stats.get("deleted_loose", 0)),
                deleted_packs=tuple(deletion_stats.get("deleted_packs", ())),
                removed_files=int(deletion_stats.get("removed_files", 0)),
                bytes_reclaimed=int(deletion_stats.get("bytes_reclaimed", 0)),
                stale_views_reaped=tuple(sorted(set(stale_reaped))),
                garbage_object_count=garbage_object_count,
                stable=True,
            )
            log("completed", report=report.to_dict(), elapsed_seconds=time.monotonic() - start_monotonic)
            with suppress(OSError):
                fsync_directory(run_dir)
            return report

    def _stale_lease_ids(self) -> list[str]:
        """Return ids of JSON leases whose live lock is currently free."""

        ids: list[str] = []
        for lease_path in self.views_dir.glob("*.json"):
            view_id = lease_path.stem
            live_path = self.views_dir / f"{view_id}.live"
            try:
                fd = os.open(live_path, os.O_RDWR | os.O_CREAT, 0o644)
            except OSError:
                continue
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    ids.append(view_id)
            finally:
                with suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
        return ids

    def _cleanup_gc_temporaries(self) -> None:
        pack_dir = self.root / "objects" / "pack"
        if not pack_dir.is_dir():
            return
        for pattern in (".gc-*.pack.tmp", ".gc-*.idx.tmp", ".gc-*.tmp"):
            for path in pack_dir.glob(pattern):
                with suppress(FileNotFoundError):
                    path.unlink()
        # Temporary packs left by an killed Dulwich add_pack/commit.  These
        # have no matching index and cannot be part of a visible pack set.
        for path in pack_dir.glob("tmp_pack_*"):
            if path.is_file() and path.suffix == ".pack":
                idx = path.with_suffix(".idx")
                if not idx.exists():
                    with suppress(FileNotFoundError):
                        path.unlink()

    def _build_replacement_pack(
        self,
        protected: set[str],
        run_id: str,
        *,
        attempt: int,
    ) -> _CandidatePack:
        pack_dir = self.root / "objects" / "pack"
        pack_dir.mkdir(parents=True, exist_ok=True)
        pack_tmp = pack_dir / f".gc-{run_id}-a{attempt}.pack.tmp"
        idx_tmp = pack_dir / f".gc-{run_id}-a{attempt}.idx.tmp"
        oids = sorted(protected)

        def records() -> Iterator[UnpackedObject]:
            for oid_hex in oids:
                obj = self.object_store[oid_hex.encode("ascii")]
                yield UnpackedObject(
                    int(obj.type_num),
                    decomp_chunks=obj.as_raw_chunks(),
                    sha=bytes.fromhex(oid_hex),
                    hash_func=hashlib.sha1,
                )

        try:
            with pack_tmp.open("wb") as pack_handle:
                entries, pack_checksum = write_pack_data(
                    pack_handle.write,
                    records(),
                    SHA1,
                    num_records=len(oids),
                    compression_level=-1,
                )
                pack_handle.flush()
                os.fsync(pack_handle.fileno())

            index_entries = sorted(
                ((oid_raw, offset, crc) for oid_raw, (offset, crc) in entries.items()),
                key=lambda item: item[0],
            )
            with idx_tmp.open("wb") as idx_handle:
                write_pack_index_v2(idx_handle, index_entries, pack_checksum)
                idx_handle.flush()
                os.fsync(idx_handle.fileno())

            final_name = f"pack-{pack_checksum.hex()}"
            final_pack = pack_dir / f"{final_name}.pack"
            final_idx = pack_dir / f"{final_name}.idx"
            os.replace(pack_tmp, final_pack)
            os.replace(idx_tmp, final_idx)
            with suppress(OSError):
                fsync_directory(pack_dir)

            candidate = _CandidatePack(
                name=final_name,
                checksum=pack_checksum,
                path=final_pack,
                object_count=len(oids),
            )
            # Validate the installed pair before any old source is removed.
            from dulwich.pack import Pack

            pack = Pack(str(pack_dir / final_name), object_format=SHA1)
            try:
                pack.check_length_and_checksum()
                if len(pack.index) != len(oids):
                    raise ArtifactServiceError(
                        f"replacement pack has {len(pack.index)} entries, expected {len(oids)}"
                    )
                for oid_hex in oids:
                    if bytes.fromhex(oid_hex) not in pack:
                        raise ArtifactServiceError(f"replacement pack misses {oid_hex}")
            finally:
                pack.close()
            return candidate
        except BaseException:
            with suppress(FileNotFoundError):
                pack_tmp.unlink()
            with suppress(FileNotFoundError):
                idx_tmp.unlink()
            raise

    @staticmethod
    def _candidate_contains(candidate: _CandidatePack, protected: set[str]) -> bool:
        from dulwich.pack import Pack

        pack = Pack(str(candidate.path.with_name(candidate.name)), object_format=SHA1)
        try:
            for oid_hex in protected:
                if bytes.fromhex(oid_hex) not in pack:
                    return False
            return True
        finally:
            pack.close()

    def _delete_to_candidate(self, candidate: _CandidatePack) -> dict[str, Any]:
        objects_dir = self.root / "objects"
        pack_dir = objects_dir / "pack"
        removed_files = 0
        bytes_reclaimed = 0
        deleted_packs: list[str] = []
        deleted_loose = 0

        # Remove every pack except the newly verified canonical pack, together
        # with its index and derived sidecars.  The candidate contains the
        # complete protected closure, including objects formerly shared with
        # removed packs.
        if pack_dir.is_dir():
            for pack_path in sorted(pack_dir.iterdir()):
                if not pack_path.is_file() or not pack_path.name.endswith(".pack"):
                    continue
                base = pack_path.stem
                if base == candidate.name:
                    continue
                sidecars = _pack_sidecars(pack_path)
                for path in sidecars:
                    try:
                        size = path.stat().st_size
                    except FileNotFoundError:
                        size = 0
                    with suppress(FileNotFoundError):
                        path.unlink()
                        removed_files += 1
                        bytes_reclaimed += size
                deleted_packs.append(base)

            # Remove collector temporary files and stale indexes that can name
            # packs which no longer exist.
            for pattern in (".gc-*.pack.tmp", ".gc-*.idx.tmp", ".gc-*.tmp", "tmp_pack_*"):
                for path in pack_dir.glob(pattern):
                    if path.is_file():
                        try:
                            size = path.stat().st_size
                        except FileNotFoundError:
                            size = 0
                        with suppress(FileNotFoundError):
                            path.unlink()
                            removed_files += 1
                            bytes_reclaimed += size
            for stale_index_name in ("multi-pack-index", "packed-refs"):
                path = pack_dir / stale_index_name
                if path.exists():
                    try:
                        size = path.stat().st_size
                    except FileNotFoundError:
                        size = 0
                    with suppress(FileNotFoundError):
                        path.unlink()
                        removed_files += 1
                        bytes_reclaimed += size

        # The candidate contains every retained object.  Remove all primary
        # loose objects: unprotected ones are garbage and protected loose
        # copies have been rewritten into the canonical pack.  This also
        # frees space immediately instead of leaving a later repack needed.
        for oid, path, size in _iter_loose_object_files(objects_dir):
            with suppress(FileNotFoundError):
                path.unlink()
                deleted_loose += 1
                removed_files += 1
                bytes_reclaimed += size
            parent = path.parent
            with suppress(OSError):
                if parent.is_dir() and not any(parent.iterdir()):
                    parent.rmdir()

        commit_graph = objects_dir / "info" / "commit-graph"
        if commit_graph.exists():
            with suppress(FileNotFoundError):
                size = commit_graph.stat().st_size
                commit_graph.unlink()
                removed_files += 1
                bytes_reclaimed += size

        with suppress(OSError):
            fsync_directory(pack_dir)
        with suppress(OSError):
            fsync_directory(objects_dir)
        for subdir in objects_dir.iterdir() if objects_dir.is_dir() else []:
            if subdir.is_dir() and re.fullmatch(r"[0-9a-f]{2}", subdir.name):
                with suppress(OSError):
                    fsync_directory(subdir)

        return {
            "deleted_loose": deleted_loose,
            "deleted_packs": deleted_packs,
            "removed_files": removed_files,
            "bytes_reclaimed": bytes_reclaimed,
        }


# A local alias used only for a clearer constructor error.
class NotAGitBareRepositoryError(ArtifactServiceError):
    pass


# Friendly aliases for callers that use role-oriented terminology.
ArtifactStore = ArtifactRepository
ArtifactService = ArtifactRepository
BuildView = ReadView
ReleaseService = ArtifactRepository
ObjectLibraryCollector = ArtifactRepository
ArtifactRepository.garbage_collect = ArtifactRepository.gc
ArtifactRepository.collect_objects = ArtifactRepository.gc
ArtifactRepository.open_build_view = ArtifactRepository.open_view
ArtifactRepository.release = ArtifactRepository.publish
ArtifactRepository.move_branch = ArtifactRepository.switch_branch


# ---------------------------------------------------------------------------
# Module-level convenience API
# ---------------------------------------------------------------------------


def _as_service(repo: str | os.PathLike[str] | ArtifactRepository) -> ArtifactRepository:
    if isinstance(repo, ArtifactRepository):
        return repo
    return ArtifactRepository(repo)


def create_repository(path: str | os.PathLike[str], branch: str = "main") -> ArtifactRepository:
    """Create a SHA-1 Reftable bare artifact repository."""

    return ArtifactRepository.create(path, branch=branch)


def open_repository(path: str | os.PathLike[str]) -> ArtifactRepository:
    """Open an existing Reftable bare artifact repository."""

    return ArtifactRepository(path)


def open_read_view(
    repo: str | os.PathLike[str] | ArtifactRepository,
) -> ReadView:
    """Open a persistent build view, owning the repository handle."""

    service = _as_service(repo)
    view = service.open_view()
    # If the caller passed a path, the view owns the service and closes it.
    if not isinstance(repo, ArtifactRepository):
        object.__setattr__(view, "_owns_service", True)
    return view


def attach_read_view(
    repo: str | os.PathLike[str] | ArtifactRepository,
    view_id: str,
) -> ReadView:
    service = _as_service(repo)
    return service.attach_read_view(view_id)


def list_read_views(
    repo: str | os.PathLike[str] | ArtifactRepository,
) -> list[ViewInfo]:
    service = _as_service(repo)
    try:
        return service.list_read_views()
    finally:
        if not isinstance(repo, ArtifactRepository):
            service.close()


def close_read_view(
    repo: str | os.PathLike[str] | ArtifactRepository,
    view_id: str,
) -> bool:
    service = _as_service(repo)
    try:
        return service.close_read_view(view_id)
    finally:
        if not isinstance(repo, ArtifactRepository):
            service.close()


def publish_release(
    repo: str | os.PathLike[str] | ArtifactRepository,
    branch: str | bytes,
    expected_old: str | bytes | None,
    new_commit: str | bytes,
    objects: Any = None,
    **kwargs: Any,
) -> PublishReceipt:
    """Convenience wrapper around :meth:`ArtifactRepository.publish`."""

    service = _as_service(repo)
    try:
        return service.publish(branch, expected_old, new_commit, objects, **kwargs)
    finally:
        if not isinstance(repo, ArtifactRepository):
            service.close()


def switch_branch(
    repo: str | os.PathLike[str] | ArtifactRepository,
    branch: str | bytes,
    commit: str | bytes,
    *,
    expected_old: str | bytes | None = None,
    **kwargs: Any,
) -> BranchMoveReceipt:
    """Convenience wrapper around :meth:`ArtifactRepository.switch_branch`."""

    service = _as_service(repo)
    try:
        return service.switch_branch(
            branch,
            commit,
            expected_old=expected_old,
            **kwargs,
        )
    finally:
        if not isinstance(repo, ArtifactRepository):
            service.close()


def collect_garbage(
    repo: str | os.PathLike[str] | ArtifactRepository,
    **kwargs: Any,
) -> GCReport:
    """Convenience wrapper around :meth:`ArtifactRepository.gc`."""

    service = _as_service(repo)
    try:
        return service.gc(**kwargs)
    finally:
        if not isinstance(repo, ArtifactRepository):
            service.close()


garbage_collect = collect_garbage
run_object_collection = collect_garbage
open_build_view = open_read_view
release_artifact = publish_release
move_branch_to_commit = switch_branch


# ---------------------------------------------------------------------------
# Command line interface
# ---------------------------------------------------------------------------


def _json_print(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Cross-process Reftable artifact lifecycle")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="create a SHA-1 Reftable bare repository")
    p_init.add_argument("--repo", required=True)
    p_init.add_argument("--branch", default="main")

    p_branches = sub.add_parser("branches", help="print current branch snapshot")
    p_branches.add_argument("--repo", required=True)

    p_views = sub.add_parser("views", help="list active read-view leases")
    p_views.add_argument("--repo", required=True)

    p_publish = sub.add_parser("publish", help="CAS-publish a new release")
    p_publish.add_argument("--repo", required=True)
    p_publish.add_argument("--branch", required=True)
    p_publish.add_argument("--expected-old", required=True)
    p_publish.add_argument("--new-commit", required=True)
    p_publish.add_argument("--objects", help="pack/bundle/source repository path")

    p_switch = sub.add_parser("switch", help="move a branch to an existing commit")
    p_switch.add_argument("--repo", required=True)
    p_switch.add_argument("--branch", required=True)
    p_switch.add_argument("--commit", required=True)
    p_switch.add_argument("--expected-old", default=None)

    p_gc = sub.add_parser("gc", help="collect unreferenced and unpinned objects")
    p_gc.add_argument("--repo", required=True)
    p_gc.add_argument("--max-attempts", type=int, default=64)

    args = parser.parse_args(argv)

    try:
        if args.command == "init":
            service = create_repository(args.repo, args.branch)
            _json_print({"repo": str(service.root), "branch": args.branch, "created": True})
            service.close()
            return 0
        if args.command == "branches":
            with ArtifactRepository(args.repo) as service:
                _json_print(service.snapshot_refs().to_dict())
            return 0
        if args.command == "views":
            _json_print([info.to_dict() for info in list_read_views(args.repo)])
            return 0
        if args.command == "publish":
            receipt = publish_release(
                args.repo,
                args.branch,
                args.expected_old,
                args.new_commit,
                args.objects,
            )
            _json_print(receipt.to_dict())
            return 0
        if args.command == "switch":
            receipt = switch_branch(
                args.repo,
                args.branch,
                args.commit,
                expected_old=args.expected_old,
            )
            _json_print(receipt.to_dict())
            return 0
        if args.command == "gc":
            report = collect_garbage(args.repo, max_attempts=args.max_attempts)
            _json_print(report.to_dict())
            return 0
    except ArtifactServiceError as exc:
        _json_print({"ok": False, "error": type(exc).__name__, "message": str(exc)})
        return 2
    except (OSError, ValueError) as exc:
        _json_print({"ok": False, "error": type(exc).__name__, "message": str(exc)})
        return 3
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
