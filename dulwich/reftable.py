# reftable.py -- Implementation of the reftable refs storage format
# Copyright (C) 2025 Jelmer Vernooij <jelmer@jelmer.uk>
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

"""Implementation of the reftable refs storage format.

The reftable format is a binary format for storing Git refs that provides
better performance and atomic operations compared to the traditional
loose refs format.

See: https://git-scm.com/docs/reftable
"""

__all__ = [
    "BLOCK_TYPE_INDEX",
    "BLOCK_TYPE_LOG",
    "BLOCK_TYPE_OBJ",
    "BLOCK_TYPE_REF",
    "CRC_DATA_SIZE",
    "DEFAULT_BLOCK_SIZE",
    "EMBEDDED_FOOTER_MARKER",
    "FINAL_PADDING_SIZE",
    "GroupRenameResult",
    "HEADER_SIZE_V1",
    "InvalidRefPrefixError",
    "EmptyRefGroupError",
    "MAX_REASONABLE_BLOCK_SIZE",
    "MAX_REASONABLE_SUFFIX_LEN",
    "MAX_SYMREF_DEPTH",
    "MIN_RECORD_SIZE",
    "REFTABLE_MAGIC",
    "REFTABLE_VERSION",
    "REF_VALUE_DELETE",
    "REF_VALUE_PEELED",
    "REF_VALUE_REF",
    "REF_VALUE_SYMREF",
    "RefNameConflictError",
    "RefReadTransaction",
    "ReftableMergeResult",
    "ReftableReadTransaction",
    "ReftableRefsContainer",
    "ReftableReader",
    "ReftableTransaction",
    "ReftableWriter",
    "LogBlock",
    "RefBlock",
    "RefRecord",
    "RefUpdate",
    "RefValue",
    "ReftableRefError",
    "compact_reftable_tables",
    "compact_reftable",
    "compact_reftables",
    "decode_varint_from_stream",
    "encode_varint",
    "merge_reftable_tables",
    "merge_reftables",
    "merge_reftable",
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

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]

import os
import random
import shutil
import struct
import sys
import tempfile
import time
import zlib
from bisect import bisect_left
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from io import BytesIO
from types import MappingProxyType, TracebackType
from typing import BinaryIO

from dulwich.errors import RefFormatError
from dulwich.object_format import SHA1
from dulwich.objects import ObjectID
from dulwich.refs import (
    LOCAL_BRANCH_PREFIX,
    SYMREF,
    Ref,
    RefsContainer,
    SymrefLoop,
    check_ref_format,
)

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from typing_extensions import Self


def decode_varint_from_stream(stream: BinaryIO) -> int | None:
    """Decode a variable-length integer from a stream."""
    result = 0
    shift = 0
    while True:
        byte = stream.read(1)
        if not byte:
            return None
        byte_val = byte[0]
        result |= (byte_val & 0x7F) << shift
        if byte_val < 0x80:
            break
        shift += 7
    return result


def encode_varint(value: int) -> bytes:
    """Encode an integer as a variable-width integer."""
    result = []
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def _encode_reftable_suffix_and_type(value: int) -> bytes:
    """Encode suffix_and_type using Git-compatible format.

    Git uses an additive format instead of proper LEB128:
    - Values < 128: Single byte (standard)
    - Values >= 128: Two bytes where byte1 + byte2 = value
    """
    if value < 128:
        return bytes([value])
    # Git's broken format: split into two bytes that add up to the value
    return bytes([0x80, value - 0x80])


def _decode_reftable_suffix_and_type(stream: BinaryIO) -> int | None:
    """Decode suffix_and_type handling both Git's broken and standard formats."""
    pos = stream.tell()
    first_byte_data = stream.read(1)
    if not first_byte_data:
        return None

    first_byte = first_byte_data[0]

    # Single byte case - most common path
    if not (first_byte & 0x80):
        return first_byte

    # Two byte case - handle missing second byte
    second_byte_data = stream.read(1)
    if not second_byte_data:
        stream.seek(pos)
        return first_byte & 0x7F

    second_byte = second_byte_data[0]

    # Multi-byte varint case - delegate to proper decoder
    if second_byte & 0x80:
        stream.seek(pos)
        return decode_varint_from_stream(stream)

    # Two-byte case: choose between Git's format and standard LEB128
    git_value = first_byte + second_byte
    git_suffix_len = git_value >> 3
    git_value_type = git_value & 7

    # Use Git's format if it produces reasonable values
    if git_suffix_len < MAX_REASONABLE_SUFFIX_LEN and git_value_type <= 3:
        return git_value

    # Fall back to standard LEB128
    return (first_byte & 0x7F) | ((second_byte & 0x7F) << 7)


# Reftable magic bytes
REFTABLE_MAGIC = b"REFT"

# Reftable version
REFTABLE_VERSION = 1

# Constants - extracted magic numbers
EMBEDDED_FOOTER_MARKER = 0x1C  # 28 - version 2 header size
HEADER_SIZE_V1 = 24
DEFAULT_BLOCK_SIZE = 4096
MAX_SYMREF_DEPTH = 5
CRC_DATA_SIZE = 64
FINAL_PADDING_SIZE = 36

# Validation limits
MAX_REASONABLE_SUFFIX_LEN = 100
MAX_REASONABLE_BLOCK_SIZE = 1000000
MIN_RECORD_SIZE = 3

# Block types
BLOCK_TYPE_REF = b"r"
BLOCK_TYPE_OBJ = b"o"
BLOCK_TYPE_LOG = b"g"
BLOCK_TYPE_INDEX = b"i"

# Value types for ref records (matching Git's format)
REF_VALUE_DELETE = 0x0  # deletion
REF_VALUE_REF = 0x1  # one object name
REF_VALUE_PEELED = 0x2  # two object names (ref + peeled)
REF_VALUE_SYMREF = 0x3  # symbolic reference


class ReftableRefError(ValueError):
    """Base class for errors in the reftable group-rename API."""


class InvalidRefPrefixError(ReftableRefError, RefFormatError):
    """A group-rename prefix is missing, malformed, or not below refs/heads/."""


class EmptyRefGroupError(ReftableRefError):
    """The source prefix does not name any live reference."""


class RefNameConflictError(ReftableRefError):
    """A renamed reference collides with another reference or its namespace."""


class ReftableMergeError(ReftableRefError):
    """A reftable merge/compaction could not be completed."""


@dataclass(frozen=True)
class GroupRenameResult:
    """The committed result of a whole-prefix reference rename."""

    source_prefix: bytes
    target_prefix: bytes
    moved: Mapping[bytes, bytes]
    updated_symrefs: Mapping[bytes, tuple[bytes, bytes]]
    table_name: str

    @property
    def moved_count(self) -> int:
        """Number of references moved from the source group."""
        return len(self.moved)

    @property
    def updated_symref_count(self) -> int:
        """Number of symbolic references whose direct target was rewritten."""
        return len(self.updated_symrefs)


@dataclass(frozen=True)
class ReftableMergeResult:
    """The committed result of an online reftable merge."""

    table_name: str
    reference_count: int
    merged_table_count: int
    deleted_table_count: int
    reclaimed_bytes: int


def normalize_group_prefix(prefix: str | bytes | Ref) -> bytes:
    """Validate and normalize a ``refs/heads/`` group prefix.

    The returned value always ends in ``/`` and is suitable for a bytewise
    prefix match over full reference names.
    """
    if isinstance(prefix, str):
        raw = os.fsencode(prefix)
    elif isinstance(prefix, (bytes, bytearray)):
        raw = bytes(prefix)
    else:
        raise InvalidRefPrefixError(f"prefix must be str or bytes, got {type(prefix)!r}")

    if not raw.startswith(LOCAL_BRANCH_PREFIX):
        raise InvalidRefPrefixError(
            f"group prefix must start with {LOCAL_BRANCH_PREFIX!r}: {raw!r}"
        )
    if not raw.endswith(b"/"):
        raise InvalidRefPrefixError(f"group prefix must end with '/': {raw!r}")

    # check_ref_format validates the name without the mandatory trailing slash.
    if not check_ref_format(Ref(raw[:-1])):
        raise InvalidRefPrefixError(f"invalid reference prefix: {raw!r}")
    return raw


def validate_rename_prefixes(source_prefix: bytes, target_prefix: bytes) -> None:
    """Validate the relationship between two group prefixes."""
    if source_prefix == target_prefix:
        raise InvalidRefPrefixError(
            f"source and target prefixes must be different: {source_prefix!r}"
        )
    if source_prefix.startswith(target_prefix) or target_prefix.startswith(
        source_prefix
    ):
        raise InvalidRefPrefixError(
            "source and target prefixes must not contain one another: "
            f"{source_prefix!r} -> {target_prefix!r}"
        )


def _ancestor_ref_names(name: bytes) -> Iterator[bytes]:
    """Yield all strict ancestor reference names of ``name``."""
    parts = name.split(b"/")
    for i in range(1, len(parts)):
        yield b"/".join(parts[:i])


def _has_descendant_name(sorted_names: Sequence[bytes], parent: bytes) -> bytes | None:
    """Return the first name in ``sorted_names`` strictly below ``parent``."""
    needle = parent + b"/"
    index = bisect_left(sorted_names, needle)
    if index < len(sorted_names) and sorted_names[index].startswith(needle):
        return sorted_names[index]
    return None


def validate_rename_conflicts(
    state: Mapping[Ref, tuple[int, bytes]],
    source_names: set[Ref],
    mapping: Mapping[Ref, Ref],
) -> None:
    """Check a planned rename against the post-commit reference namespace."""
    sorted_state = sorted(bytes(name) for name in state)
    destinations = [bytes(new) for new in mapping.values()]
    destination_set = set(destinations)

    for old, new_ref in mapping.items():
        new = bytes(new_ref)
        if new in state and Ref(new) not in source_names:
            raise RefNameConflictError(
                f"cannot rename {bytes(old)!r} to existing reference {new!r}"
            )

        for ancestor in _ancestor_ref_names(new):
            if ancestor in state and Ref(ancestor) not in source_names:
                raise RefNameConflictError(
                    f"new reference {new!r} conflicts with parent reference "
                    f"{ancestor!r}"
                )
            if ancestor in destination_set:
                raise RefNameConflictError(
                    f"new reference {new!r} conflicts with renamed parent "
                    f"{ancestor!r}"
                )

        descendant = _has_descendant_name(sorted_state, new)
        if descendant is not None and Ref(descendant) not in source_names:
            raise RefNameConflictError(
                f"new reference {new!r} conflicts with child reference "
                f"{descendant!r}"
            )

    for new in destinations:
        descendant = _has_descendant_name(sorted(destination_set), new)
        if descendant is not None:
            raise RefNameConflictError(
                f"renamed references {new!r} and {descendant!r} form a "
                "parent/child conflict"
            )


def _encode_ref_value(value_type: int, value: bytes) -> bytes:
    """Encode a ref value based on its type."""
    if value_type == REF_VALUE_DELETE:
        return b""
    elif value_type == REF_VALUE_REF:
        # Convert hex string to binary if needed
        if len(value) == SHA1.hex_length:
            return bytes.fromhex(value.decode())
        else:
            return value
    elif value_type == REF_VALUE_PEELED:
        # Convert hex strings to binary if needed
        if len(value) == 2 * SHA1.hex_length:
            return bytes.fromhex(value.decode())
        else:
            return value
    elif value_type == REF_VALUE_SYMREF:
        # varint(target_len) + target
        return encode_varint(len(value)) + value
    else:
        raise ValueError(f"Unknown ref value type: {value_type}")


def _decode_ref_value(stream: BinaryIO, value_type: int) -> bytes:
    """Decode a ref value from stream based on its type."""
    if value_type == REF_VALUE_DELETE:
        return b""
    elif value_type == REF_VALUE_REF:
        value = stream.read(SHA1.oid_length)
        if len(value) != SHA1.oid_length:
            raise ValueError("Unexpected end of stream while reading ref value")
        # Convert to hex string for interface compatibility
        return value.hex().encode()
    elif value_type == REF_VALUE_PEELED:
        value = stream.read(SHA1.oid_length * 2)
        if len(value) != SHA1.oid_length * 2:
            raise ValueError("Unexpected end of stream while reading peeled value")
        # Convert to hex string for interface compatibility
        return value.hex().encode()
    elif value_type == REF_VALUE_SYMREF:
        target_len = decode_varint_from_stream(stream)
        if target_len is None:
            raise ValueError("Unexpected end of stream while reading target length")
        value = stream.read(target_len)
        if len(value) != target_len:
            raise ValueError("Unexpected end of stream while reading symref target")
        return value
    else:
        raise ValueError(f"Unknown ref value type: {value_type}")


@dataclass
class RefValue:
    """A reference value with its type."""

    value_type: int
    value: bytes

    @property
    def is_symbolic(self) -> bool:
        """Check if this is a symbolic reference."""
        return self.value_type == REF_VALUE_SYMREF

    @property
    def is_deletion(self) -> bool:
        """Check if this is a deletion."""
        return self.value_type == REF_VALUE_DELETE

    @property
    def is_peeled(self) -> bool:
        """Check if this is a peeled reference."""
        return self.value_type == REF_VALUE_PEELED

    def get_sha(self) -> bytes | None:
        """Get the SHA1 value (for regular or peeled refs)."""
        if self.value_type == REF_VALUE_REF:
            return self.value
        elif self.value_type == REF_VALUE_PEELED:
            return self.value[: SHA1.hex_length]
        return None


class RefUpdate:
    """A reference update operation."""

    def __init__(self, name: bytes, value_type: int, value: bytes):
        """Initialize RefUpdate.

        Args:
          name: Reference name
          value_type: Type of reference value
          value: Reference value
        """
        self.name = name
        self.value_type = value_type
        self.value = value


class RefRecord:
    """A reference record in a reftable."""

    def __init__(
        self, refname: bytes, value_type: int, value: bytes, update_index: int = 0
    ):
        """Initialize RefRecord.

        Args:
          refname: Reference name
          value_type: Type of reference value
          value: Reference value
          update_index: Update index for the reference
        """
        self.refname = refname
        self.value_type = value_type
        self.value = value
        self.update_index = update_index

    def encode(self, prefix: bytes = b"", min_update_index: int = 0) -> bytes:
        """Encode the ref record with prefix compression."""
        common_prefix_len = 0
        for i in range(min(len(prefix), len(self.refname))):
            if prefix[i] != self.refname[i]:
                break
            common_prefix_len += 1

        suffix = self.refname[common_prefix_len:]

        # Encode according to Git format:
        # varint(prefix_length)
        # varint((suffix_length << 3) | value_type)
        # suffix
        # varint(update_index_delta)
        # value?
        result = encode_varint(common_prefix_len)
        result += _encode_reftable_suffix_and_type((len(suffix) << 3) | self.value_type)
        result += suffix

        # Calculate update_index_delta
        update_index_delta = self.update_index - min_update_index
        result += encode_varint(update_index_delta)

        # Encode value based on type
        result += _encode_ref_value(self.value_type, self.value)

        return result

    @classmethod
    def decode(
        cls, stream: BinaryIO, prefix: bytes = b"", min_update_index: int = 0
    ) -> tuple["RefRecord", bytes]:
        """Decode a ref record from a stream. Returns (record, full_refname)."""
        # Read prefix length
        prefix_len = decode_varint_from_stream(stream)
        if prefix_len is None:
            raise ValueError("Unexpected end of stream while reading prefix length")

        # Read combined suffix_length and value_type
        suffix_and_type = _decode_reftable_suffix_and_type(stream)
        if suffix_and_type is None:
            raise ValueError("Unexpected end of stream while reading suffix_and_type")

        suffix_len = suffix_and_type >> 3
        value_type = suffix_and_type & 0x7

        # Read suffix
        suffix = stream.read(suffix_len)
        if len(suffix) != suffix_len:
            raise ValueError("Unexpected end of stream while reading suffix")

        refname = prefix[:prefix_len] + suffix

        # Read update_index_delta
        update_index_delta = decode_varint_from_stream(stream)
        if update_index_delta is None:
            raise ValueError(
                "Unexpected end of stream while reading update_index_delta"
            )

        update_index = min_update_index + update_index_delta

        # Read value based on type
        value = _decode_ref_value(stream, value_type)

        return cls(refname, value_type, value, update_index), refname


class LogBlock:
    """A block containing reflog records - simplified for empty blocks only."""

    def encode(self) -> bytes:
        """Encode empty log block for Git compatibility."""
        # Git expects compressed empty data for new repos
        return zlib.compress(b"")


class RefBlock:
    """A block containing reference records."""

    def __init__(self) -> None:
        """Initialize RefBlock."""
        self.refs: list[RefRecord] = []

    def add_ref(
        self, refname: bytes, value_type: int, value: bytes, update_index: int = 1
    ) -> None:
        """Add a reference to the block."""
        self.refs.append(RefRecord(refname, value_type, value, update_index))

    def _create_embedded_footer(
        self, ref_offsets: list[int], header_data: bytes
    ) -> bytes:
        """Create the embedded footer pattern Git uses."""
        result = BytesIO()
        result.write(b"\x00\x00")  # padding

        if len(self.refs) == 1:
            # Single ref pattern
            result.write(bytes([EMBEDDED_FOOTER_MARKER]))
            result.write(b"\x00\x01")
        else:
            # Multiple refs pattern
            result.write(bytes([EMBEDDED_FOOTER_MARKER]))
            result.write(b"\x00\x00")  # first restart offset (always 0)

            # Special offset calculation: second_ref_offset + EMBEDDED_FOOTER_MARKER
            if len(ref_offsets) > 0:
                special_offset = ref_offsets[0] + EMBEDDED_FOOTER_MARKER
                result.write(struct.pack("B", special_offset))
            else:
                result.write(b"\x00")

            result.write(b"\x00")  # padding byte
            result.write(struct.pack("B", 2))  # restart count (Git always uses 2)

        # Add header copy
        if header_data and len(header_data) >= HEADER_SIZE_V1:
            result.write(header_data[:HEADER_SIZE_V1])
        else:
            # Create a minimal header copy
            result.write(REFTABLE_MAGIC)
            result.write(b"\x01\x00\x10\x00")  # version 1, block size 4096
            result.write(b"\x00" * 16)  # min/max update indices

        # Final padding
        result.write(b"\x00\x00\x00\x00")

        return result.getvalue()

    def encode(
        self,
        min_update_index: int = 0,
        embed_footer: bool = False,
        header_data: bytes = b"",
    ) -> bytes:
        """Encode the ref block with restart points for Git compatibility."""
        # Sort refs by name
        self.refs.sort(key=lambda r: r.refname)

        # Encode refs with prefix compression
        ref_data = BytesIO()
        prefix = b""
        ref_offsets = []

        for i, ref in enumerate(self.refs):
            # Record offset for restart points
            if i > 0:  # Git records offsets starting from second ref
                ref_offsets.append(ref_data.tell())

            encoded = ref.encode(prefix, min_update_index)
            ref_data.write(encoded)
            prefix = ref.refname

        record_data = ref_data.getvalue()

        # Git uses embedded footer format for ref blocks
        result = BytesIO()
        result.write(record_data)
        result.write(self._create_embedded_footer(ref_offsets, header_data))

        return result.getvalue()

    @classmethod
    def _find_ref_data_end(cls, data: bytes) -> int:
        """Find where ref records end in the data.

        Git embeds a footer at the end of ref blocks that contains offset
        information. This footer is marked by a special pattern (0x00 0x00 0x1c)
        where 0x1c (28) represents the version 2 header size.

        Args:
            data: The raw block data to search

        Returns:
            The position where ref records end and footer begins
        """
        # Look for embedded footer marker pattern
        marker_pattern = b"\x00\x00" + bytes([EMBEDDED_FOOTER_MARKER])
        marker_pos = data.find(marker_pattern)
        if marker_pos > 0:
            return marker_pos

        # Fallback: use most of the data, leaving room for footer
        return max(0, len(data) - 50)

    @classmethod
    def decode(cls, data: bytes, min_update_index: int = 0) -> "RefBlock":
        """Decode a ref block from bytes.

        Records are length-delimited, so they are decoded from the start of
        the block rather than locating the embedded footer by byte pattern.
        That heuristic could mistake object IDs containing the footer marker
        (for example a SHA ending in ``00001c``) for the footer.  Parsing
        stops once the embedded footer/padding is reached and cannot form a
        complete record.
        """
        block = cls()
        if not data:
            return block

        stream = BytesIO(data)
        prefix = b""

        while stream.tell() < len(data):
            # Save position to check for progress
            pos_before = stream.tell()

            # Check if we have enough data for a minimal record
            remaining = len(data) - stream.tell()
            if remaining < MIN_RECORD_SIZE:
                break

            try:
                ref, prefix = RefRecord.decode(stream, prefix, min_update_index)
                # Skip metadata/footer-derived records with empty refnames.
                if ref.refname:
                    block.refs.append(ref)
            except ValueError:
                # We have reached the embedded footer, padding, or invalid
                # trailing bytes.  All complete records before it are kept.
                break

            # Ensure we made progress to avoid infinite loops
            if stream.tell() == pos_before:
                break

        return block


class ReftableWriter:
    """Writer for reftable files."""

    def __init__(
        self,
        f: BinaryIO,
        auto_create_head: bool = True,
        is_batch_operation: bool = False,
    ):
        """Initialize ReftableWriter.

        Args:
          f: Binary file object to write to
          auto_create_head: Whether to automatically create HEAD reference
          is_batch_operation: Whether this is a batch operation
        """
        self.f = f
        self.refs: dict[bytes, tuple[int, bytes]] = {}
        self.refs_order: list[bytes] = []  # Track insertion order for update indices
        self._written_data: list[bytes] = []  # Track written data for CRC calculation
        self.min_update_index = 1
        self.max_update_index = 1
        self.auto_create_head = auto_create_head
        self.is_batch_operation = (
            is_batch_operation  # Track if this is a batch operation
        )

    def add_ref(self, refname: bytes, sha: bytes) -> None:
        """Add a direct reference."""
        self.refs[refname] = (REF_VALUE_REF, sha)
        if refname not in self.refs_order:
            self.refs_order.append(refname)

        self._maybe_auto_create_head()

    def add_symbolic_ref(self, refname: bytes, target: bytes) -> None:
        """Add a symbolic reference."""
        self.refs[refname] = (REF_VALUE_SYMREF, target)
        if refname not in self.refs_order:
            # HEAD should always be first (like git does)
            if refname == b"HEAD":
                self.refs_order.insert(0, refname)
            else:
                self.refs_order.append(refname)
        else:
            # Update existing ref (e.g., if HEAD was auto-created and now explicitly set)
            pass

    def delete_ref(self, refname: bytes) -> None:
        """Mark a reference as deleted."""
        self.refs[refname] = (REF_VALUE_DELETE, b"")
        if refname not in self.refs_order:
            self.refs_order.append(refname)

    def _maybe_auto_create_head(self) -> None:
        """Auto-create HEAD -> refs/heads/master if needed (Git compatibility)."""
        if self.auto_create_head and b"HEAD" not in self.refs:
            # Git always creates HEAD -> refs/heads/master by default
            self.refs[b"HEAD"] = (REF_VALUE_SYMREF, b"refs/heads/master")
            self.refs_order.insert(0, b"HEAD")

    def write(self) -> None:
        """Write the reftable to the file."""
        # Skip recalculation if max_update_index was already set higher than default
        # This preserves Git's behavior for symbolic-ref operations
        # Also skip for batch operations where min == max by design
        if (
            not self.is_batch_operation
            and self.max_update_index <= self.min_update_index
            and self.refs_order
        ):
            # Calculate max_update_index based on actual number of refs
            self.max_update_index = self.min_update_index + len(self.refs_order) - 1

        # Write header
        self._write_header()

        # Write ref blocks (includes embedded footer)
        self._write_ref_blocks()

        # Git embeds the footer within the ref block for small files,
        # so we only need to add final padding and CRC
        self._write_final_padding()

    def _write_header(self) -> None:
        """Write the reftable header."""
        # Magic bytes
        header_data = REFTABLE_MAGIC

        # Version + block size (4 bytes total, big-endian network order)
        # Format: uint8(version) + uint24(block_size)
        version_and_blocksize = (REFTABLE_VERSION << 24) | (
            DEFAULT_BLOCK_SIZE & 0xFFFFFF
        )
        header_data += struct.pack(">I", version_and_blocksize)

        # Min/max update index (timestamps) (big-endian network order)
        # Git uses increasing sequence numbers for update indices
        header_data += struct.pack(">Q", self.min_update_index)  # min_update_index
        header_data += struct.pack(">Q", self.max_update_index)  # max_update_index

        # Store header for footer
        self.header_data = header_data
        self.f.write(header_data)
        self._written_data.append(header_data)

    def _get_ref_update_indices(self) -> dict[bytes, int]:
        """Get update indices for all refs based on operation type.

        In batch operations, all refs get the same update index (timestamp).
        In non-batch operations, refs are assigned sequential indices starting
        from min_update_index.

        Returns:
            dict[bytes, int]: Mapping of ref names to their update indices
        """
        if self.is_batch_operation:
            # All refs get same index in batch
            return {name: self.min_update_index for name in self.refs_order}
        elif hasattr(self, "_ref_update_indices"):
            # Use provided indices
            return self._ref_update_indices  # type: ignore[no-any-return]
        elif len(self.refs_order) == 1 and self.refs_order[0] == b"HEAD":
            # Special case for single HEAD symbolic ref
            value_type, _ = self.refs[b"HEAD"]
            if value_type == REF_VALUE_SYMREF:
                return {b"HEAD": self.max_update_index}
            else:
                return {b"HEAD": self.min_update_index}
        else:
            # Sequential indices
            indices = {}
            for i, name in enumerate(self.refs_order):
                indices[name] = self.min_update_index + i
            return indices

    def _write_ref_blocks(self) -> None:
        """Write reference blocks."""
        # Only write block if we have refs
        if not self.refs:
            return

        # Write refs in insertion order to preserve update indices like Git
        block = RefBlock()

        # Get update indices for all refs
        update_indices = self._get_ref_update_indices()

        # Add refs to block with their update indices
        for refname in self.refs_order:
            value_type, value = self.refs[refname]
            update_index = update_indices[refname]
            block.add_ref(refname, value_type, value, update_index)

        # Generate block data (may use embedded footer for small blocks)
        block_data = block.encode(
            min_update_index=self.min_update_index, header_data=self.header_data
        )

        # Write block type
        block_header = BLOCK_TYPE_REF
        self.f.write(block_header)
        self._written_data.append(block_header)

        # Write block length (3 bytes, big-endian network order)
        length_bytes = len(block_data).to_bytes(3, "big")
        self.f.write(length_bytes)
        self._written_data.append(length_bytes)

        # Write block data
        self.f.write(block_data)
        self._written_data.append(block_data)

    def _write_final_padding(self) -> None:
        """Write final padding and CRC for Git compatibility."""
        # Git writes exactly 40 bytes after the ref block (which includes embedded footer)
        # This is 36 bytes of zeros followed by 4-byte CRC
        padding = b"\x00" * FINAL_PADDING_SIZE
        self.f.write(padding)
        self._written_data.append(padding)

        # Calculate CRC over the last 64 bytes before CRC position
        # Collect all data written so far
        all_data = b"".join(self._written_data)

        # CRC is calculated over the 64 bytes before the CRC itself
        if len(all_data) >= CRC_DATA_SIZE:
            crc_data = all_data[-CRC_DATA_SIZE:]
        else:
            # Pad with zeros if file is too small
            crc_data = all_data + b"\x00" * (CRC_DATA_SIZE - len(all_data))

        crc = zlib.crc32(crc_data) & 0xFFFFFFFF
        self.f.write(struct.pack(">I", crc))


class ReftableReader:
    """Reader for reftable files."""

    def __init__(self, f: BinaryIO):
        """Initialize ReftableReader.

        Args:
          f: Binary file object to read from
        """
        self.f = f
        self._read_header()
        self.refs: dict[bytes, tuple[int, bytes]] = {}
        self._read_blocks()

    def _read_header(self) -> None:
        """Read and validate the reftable header."""
        # Read magic bytes
        magic = self.f.read(4)
        if magic != REFTABLE_MAGIC:
            raise ValueError(f"Invalid reftable magic: {magic!r}")

        # Read version + block size (4 bytes total, big-endian network order)
        # Format: uint8(version) + uint24(block_size)
        version_and_blocksize = struct.unpack(">I", self.f.read(4))[0]
        version = (version_and_blocksize >> 24) & 0xFF  # First byte
        block_size = version_and_blocksize & 0xFFFFFF  # Last 3 bytes

        if version != REFTABLE_VERSION:
            raise ValueError(f"Unsupported reftable version: {version}")

        self.block_size = block_size

        # Read min/max update index (big-endian network order)
        self.min_update_index = struct.unpack(">Q", self.f.read(8))[0]
        self.max_update_index = struct.unpack(">Q", self.f.read(8))[0]

    def _read_blocks(self) -> None:
        """Read all blocks from the reftable."""
        while True:
            # Read block type
            block_type = self.f.read(1)
            if not block_type:
                break

            # Read block length (3 bytes, big-endian network order)
            length_bytes = self.f.read(3)
            if len(length_bytes) < 3:
                break
            # Convert 3-byte big-endian to int
            block_length = int.from_bytes(length_bytes, "big")

            # Read block data
            block_data = self.f.read(block_length)

            if block_type == BLOCK_TYPE_REF:
                self._process_ref_block(block_data)
            # TODO: Handle other block types

            # Stop if we encounter footer header copy
            if (
                block_type == b"R" and block_length > MAX_REASONABLE_BLOCK_SIZE
            ):  # Likely parsing footer as block
                break

    def _process_ref_block(self, data: bytes) -> None:
        """Process a reference block."""
        block = RefBlock.decode(data, min_update_index=self.min_update_index)
        for ref in block.refs:
            # Store all refs including deletion records - deletion handling is done at container level
            self.refs[ref.refname] = (ref.value_type, ref.value)

    def get_ref(self, refname: bytes) -> tuple[int, bytes] | None:
        """Get a reference by name."""
        return self.refs.get(refname)

    def all_refs(self) -> dict[bytes, tuple[int, bytes]]:
        """Get all references."""
        return self.refs.copy()


class ReftableReadTransaction(RefsContainer):
    """A stable, read-only snapshot of a reftable stack.

    The complete visible reference graph is loaded when the transaction is
    opened.  Later commits by other processes therefore do not affect the
    transaction, while a newly opened transaction sees the latest committed
    state.
    """

    def __init__(self, container: "ReftableRefsContainer") -> None:
        """Create and populate a read transaction from ``container``."""
        super().__init__(logger=container._logger)
        self._container = container
        self._snapshot: dict[Ref, tuple[int, bytes]] = {}
        self._table_names: list[str] = []
        self._closed = False

        # The shared lock only protects the short snapshot load from a merge
        # that is unlinking obsolete table files.  The materialized snapshot
        # itself remains valid after the lock is released and the transaction
        # stays open for an arbitrary amount of time.
        with container._file_lock("readers.lock", exclusive=False):
            table_names = container._read_tables_list_names()
            snapshot, _ = container._read_state_for_table_names(table_names)
            self._snapshot = snapshot
            self._table_names = table_names

    def __enter__(self) -> Self:
        """Return the transaction."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the transaction."""
        self.close()

    def close(self) -> None:
        """Release resources held by the transaction."""
        self._closed = True

    @property
    def table_names(self) -> tuple[str, ...]:
        """Names of the tables included in this snapshot."""
        return tuple(self._table_names)

    def snapshot(self) -> Mapping[Ref, tuple[int, bytes]]:
        """Return the immutable merged ``(value_type, value)`` snapshot."""
        return MappingProxyType(self._snapshot)

    def list_refs(self) -> list[Ref]:
        """List all actual reference names in the snapshot, sorted."""
        return sorted(self._snapshot)

    def ref_names(self) -> list[Ref]:
        """Alias for :meth:`list_refs`."""
        return self.list_refs()

    def allkeys(self) -> set[Ref]:
        """Return all actual reference names in the snapshot."""
        return set(self._snapshot)

    def read_loose_ref(self, name: Ref) -> bytes:
        """Read a raw reference value without following symbolic targets.

        Direct references return their hexadecimal object ID.  Symbolic
        references return the Git-style ``ref: <target>`` representation.
        Peeled references return their primary object ID.
        """
        ref = Ref(bytes(name))
        record = self._snapshot.get(ref)
        if record is None:
            raise KeyError(name)

        value_type, value = record
        if value_type == REF_VALUE_REF:
            return value
        if value_type == REF_VALUE_SYMREF:
            return SYMREF + value
        if value_type == REF_VALUE_PEELED:
            return value[: SHA1.hex_length]
        raise ValueError(f"Unknown ref value type: {value_type}")

    def read_raw_ref(self, name: Ref) -> bytes:
        """Alias for :meth:`read_loose_ref`."""
        return self.read_loose_ref(name)

    def follow(self, name: Ref) -> tuple[list[Ref], ObjectID | None]:
        """Follow symbolic references inside this fixed snapshot."""
        current = Ref(bytes(name))
        refnames: list[Ref] = []

        for _ in range(MAX_SYMREF_DEPTH):
            refnames.append(current)
            record = self._snapshot.get(current)
            if record is None:
                raise KeyError(current)

            value_type, value = record
            if value_type in (REF_VALUE_REF, REF_VALUE_PEELED):
                return refnames, ObjectID(value[: SHA1.hex_length])
            if value_type == REF_VALUE_SYMREF:
                current = Ref(value)
                continue
            raise ValueError(f"Unknown ref value type: {value_type}")

        raise SymrefLoop(name, MAX_SYMREF_DEPTH)

    def resolve_ref(self, name: Ref) -> ObjectID:
        """Resolve a reference chain to its final object ID."""
        _, sha = self.follow(name)
        if sha is None:  # pragma: no cover - follow always returns a SHA here
            raise KeyError(name)
        return sha

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Return direct (including peeled) references in the snapshot."""
        result: dict[Ref, ObjectID] = {}
        for name, (value_type, value) in self._snapshot.items():
            if value_type == REF_VALUE_REF:
                result[name] = ObjectID(value)
            elif value_type == REF_VALUE_PEELED:
                result[name] = ObjectID(value[: SHA1.hex_length])
        return result

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Return the cached peeled value, if the record contains one."""
        record = self._snapshot.get(Ref(bytes(name)))
        if record is None:
            return None
        value_type, value = record
        if value_type == REF_VALUE_PEELED:
            return ObjectID(value[SHA1.hex_length : 2 * SHA1.hex_length])
        if value_type == REF_VALUE_REF:
            return ObjectID(value)
        return None


class _ReftableBatchContext:
    """Context manager for batching reftable updates."""

    def __init__(self, refs_container: "ReftableRefsContainer") -> None:
        self.refs_container = refs_container

    def __enter__(self) -> Self:
        self.refs_container._batch_mode = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.refs_container._batch_mode = False
        if exc_type is None:  # Only flush if no exception occurred
            self.refs_container._flush_pending_updates()


class ReftableRefsContainer(RefsContainer):
    """A refs container backed by the reftable format."""

    def __init__(
        self,
        path: str | bytes,
        logger: Callable[
            [bytes, bytes, bytes, bytes | None, int | None, int | None, bytes], None
        ]
        | None = None,
    ) -> None:
        """Initialize a reftable refs container.

        Args:
            path: Path to the reftable directory
            logger: Optional logger for reflog
        """
        super().__init__(logger=logger)
        # Normalize path to string
        if isinstance(path, bytes):
            self.path = os.fsdecode(path)
        else:
            self.path = path
        self.reftable_dir = os.path.join(self.path, "reftable")
        if not os.path.exists(self.reftable_dir):
            os.makedirs(self.reftable_dir)
        self.tables_list_path = os.path.join(self.reftable_dir, "tables.list")
        self._pending_updates: list[RefUpdate] = []  # Buffer for batching ref updates
        self._ref_update_indices: dict[
            bytes, int
        ] = {}  # Track chronological update index for each ref
        self._batch_mode = False  # Track whether we're in batch mode
        self._table_temp_counter = 0

        # Create refs/heads marker file for Git compatibility
        self._ensure_refs_heads_marker()

    def _ensure_refs_heads_marker(self) -> None:
        """Ensure refs/heads marker file exists for Git compatibility.

        Git expects a refs/heads file (not directory) to exist when using
        reftables. This file contains a marker message indicating that the
        repository uses the reftable format instead of loose refs.
        """
        refs_dir = os.path.join(self.path, "refs")
        if not os.path.exists(refs_dir):
            os.makedirs(refs_dir)

        refs_heads_path = os.path.join(refs_dir, "heads")

        # If refs/heads is a directory, remove it
        if os.path.isdir(refs_heads_path):
            shutil.rmtree(refs_heads_path)

        # Create marker file if it doesn't exist
        if not os.path.exists(refs_heads_path):
            with open(refs_heads_path, "wb") as f:
                f.write(b"this repository uses the reftable format\n")

    def _read_table_file(self, table_file: str) -> BinaryIO:
        """Context manager helper to open and read a reftable file."""
        return open(table_file, "rb")

    def _load_ref_update_indices(self) -> None:
        """Load the update indices for all refs from existing reftable files."""
        for table_file in self._get_table_files():
            with self._read_table_file(table_file) as f:
                # Read header to get min_update_index
                f.seek(0)
                reader = ReftableReader(f)

                # Read the ref block to get individual update indices
                f.seek(HEADER_SIZE_V1)  # Skip header
                block_type = f.read(1)
                if block_type == BLOCK_TYPE_REF:
                    length_bytes = f.read(3)
                    block_length = (
                        (length_bytes[0] << 16)
                        | (length_bytes[1] << 8)
                        | length_bytes[2]
                    )
                    block_data = f.read(block_length)

                    # Parse the block to get refs with their update indices
                    block = RefBlock.decode(
                        block_data, min_update_index=reader.min_update_index
                    )
                    for ref in block.refs:
                        # Store the update index for each ref
                        # This preserves the chronological order
                        self._ref_update_indices[ref.refname] = ref.update_index

    def _get_next_update_index(self) -> int:
        """Get the next available update index across all tables."""
        # Find the highest update index used so far by reading all tables
        max_index = 0
        table_files = self._get_table_files()

        if not table_files:
            # No existing tables, but Git starts with HEAD at index 1
            # Our first operations start at index 2
            return 2

        for table_file in table_files:
            with self._read_table_file(table_file) as f:
                reader = ReftableReader(f)
                max_index = max(max_index, reader.max_update_index)

        return max_index + 1

    @staticmethod
    def _validate_table_name(table_name: str) -> None:
        """Validate that a tables.list entry is a safe basename."""
        # tables.list is repository data that dulwich did not necessarily
        # write. Every name git and dulwich emit is a bare "<...>.ref"
        # basename, so reject any name with a path separator, drive/root
        # component or "." / ".." before joining it under reftable_dir.
        if (
            "/" in table_name
            or "\\" in table_name
            or ":" in table_name
            or os.path.isabs(table_name)
            or table_name in (os.curdir, os.pardir)
        ):
            raise ValueError(f"invalid reftable name {table_name!r}")

    @contextmanager
    def _file_lock(
        self, lock_name: str, *, exclusive: bool = True, timeout: float | None = None
    ) -> Iterator[int]:
        """Acquire an advisory POSIX lock for this reftable directory.

        ``flock`` locks are released automatically when the process exits or
        is killed, which is essential for crash recovery.
        """
        if fcntl is None:  # pragma: no cover - exercised on POSIX
            raise RuntimeError("file locking is not supported on this platform")

        lock_path = os.path.join(self.reftable_dir, lock_name)
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            lock_flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            if timeout is None:
                fcntl.flock(fd, lock_flags)
            else:
                deadline = time.monotonic() + timeout
                while True:
                    try:
                        fcntl.flock(fd, lock_flags | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(
                                f"timed out waiting for reftable lock {lock_name!r}"
                            ) from None
                        time.sleep(0.01)
            yield fd
        finally:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @staticmethod
    def _fsync_directory(directory: str) -> None:
        """Fsync a directory so renames and unlinks are durable."""
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        fd = os.open(directory, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _read_tables_list_names(self) -> list[str]:
        """Read the committed ordered table names from ``tables.list``."""
        try:
            with open(self.tables_list_path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            return []

        names: list[str] = []
        for line in data.splitlines():
            table_name = os.fsdecode(line.strip())
            if not table_name:
                continue
            self._validate_table_name(table_name)
            names.append(table_name)
        return names

    def _write_tables_list_atomic(self, table_names: Sequence[str]) -> None:
        """Atomically replace ``tables.list`` and fsync the directory."""
        fd, temporary_path = tempfile.mkstemp(
            prefix=".tables.list.", suffix=".tmp", dir=self.reftable_dir
        )
        try:
            with os.fdopen(fd, "wb") as f:
                for table_name in table_names:
                    encoded = (
                        table_name.encode("utf-8")
                        if isinstance(table_name, str)
                        else bytes(table_name)
                    )
                    f.write(encoded + b"\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(temporary_path, self.tables_list_path)
            self._fsync_directory(self.reftable_dir)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_path)
            raise

    def _get_table_files(self) -> list[str]:
        """Get ordered reftable file paths from the committed tables.list."""
        if not os.path.exists(self.reftable_dir):
            return []
        return [
            os.path.join(self.reftable_dir, table_name)
            for table_name in self._read_tables_list_names()
        ]

    def _read_state_for_table_names(
        self, table_names: Sequence[str]
    ) -> tuple[dict[Ref, tuple[int, bytes]], int]:
        """Merge the supplied ordered table names and return the max index."""
        all_refs: dict[Ref, tuple[int, bytes]] = {}
        max_update_index = 0
        for table_name in table_names:
            table_path = os.path.join(self.reftable_dir, table_name)
            with self._read_table_file(table_path) as f:
                reader = ReftableReader(f)
            max_update_index = max(
                max_update_index, reader.max_update_index
            )
            for refname, (value_type, value) in reader.refs.items():
                ref = Ref(refname)
                if value_type == REF_VALUE_DELETE:
                    all_refs.pop(ref, None)
                else:
                    all_refs[ref] = (value_type, value)
        return all_refs, max_update_index

    def _read_committed_state(self) -> dict[Ref, tuple[int, bytes]]:
        """Merge the currently committed table stack in list order.

        ``tables.list`` is the commit-order log.  Every table is immutable
        once published; a commit is the atomic replacement of this list.
        """
        state, _ = self._read_state_for_table_names(self._read_tables_list_names())
        return state

    def _read_all_tables(self) -> dict[Ref, tuple[int, bytes]]:
        """Read all reftable files and merge results."""
        return self._read_committed_state()

    def read_transaction(self) -> ReftableReadTransaction:
        """Open a stable read-only transaction at the current commit."""
        return ReftableReadTransaction(self)

    def transaction(self, *, read_only: bool = True) -> ReftableReadTransaction:
        """Open a reference transaction.

        The reftable implementation currently provides the snapshot read
        transaction required by the group-rename workflow.  Write operations
        remain the existing serialized container methods and the atomic group
        rename/merge APIs.
        """
        if not read_only:
            raise NotImplementedError("write transactions are not supported")
        return self.read_transaction()

    def snapshot(self) -> ReftableReadTransaction:
        """Alias for :meth:`read_transaction`."""
        return self.read_transaction()

    def allkeys(self) -> set[Ref]:
        """Return set of all ref names."""
        refs = self._read_all_tables()
        result = set(refs.keys())

        # For symbolic refs, also include their targets as implicit refs
        for refname, (value_type, value) in refs.items():
            if value_type == REF_VALUE_SYMREF:
                # Add the target ref as an implicit ref
                target = value
                result.add(Ref(target))

        return result

    def follow(self, name: Ref) -> tuple[list[Ref], ObjectID | None]:
        """Follow a reference name.

        Returns: a tuple of (refnames, sha), where refnames are the names of
            references in the chain
        """
        refnames: list[Ref] = []
        current = name
        refs = self._read_all_tables()

        for _ in range(MAX_SYMREF_DEPTH):
            refnames.append(current)
            ref_data = refs.get(current)
            if ref_data is None:
                raise KeyError(current)

            value_type, value = ref_data
            if value_type == REF_VALUE_REF:
                return refnames, ObjectID(value)
            if value_type == REF_VALUE_PEELED:
                return refnames, ObjectID(
                    value[: SHA1.hex_length]
                )  # First SHA1 hex chars
            if value_type == REF_VALUE_SYMREF:
                current = Ref(value)
                continue

            # Unknown value type
            raise ValueError(f"Unknown ref value type: {value_type}")

        # Too many levels of indirection
        raise ValueError(f"Too many levels of symbolic ref indirection for {name!r}")

    def __getitem__(self, name: Ref) -> ObjectID:
        """Get the SHA1 for a reference name.

        This method follows all symbolic references.
        """
        _, sha = self.follow(name)
        if sha is None:
            raise KeyError(name)
        return sha

    def read_loose_ref(self, name: Ref) -> bytes:
        """Read a reference value without following symbolic refs.

        Args:
            name: the refname to read
        Returns: The contents of the ref file.
                 For symbolic refs, returns b"ref: <target>"
        Raises:
            KeyError: if the ref does not exist
        """
        refs = self._read_all_tables()
        ref_data = refs.get(name)

        if ref_data is None:
            raise KeyError(name)

        value_type, value = ref_data
        if value_type == REF_VALUE_REF:
            return value
        elif value_type == REF_VALUE_SYMREF:
            # Return in Git format: "ref: <target>"
            return SYMREF + value
        elif value_type == REF_VALUE_PEELED:
            # Return the first SHA (not the peeled one)
            return value[: SHA1.hex_length]  # First SHA1 hex chars

        raise ValueError(f"Unknown ref value type: {value_type}")

    def get_packed_refs(self) -> dict[Ref, ObjectID]:
        """Get packed refs. Reftable doesn't distinguish packed/loose."""
        refs = self._read_all_tables()
        result = {}
        for name, (value_type, value) in refs.items():
            if value_type == REF_VALUE_REF:
                result[name] = ObjectID(value)
            elif value_type == REF_VALUE_PEELED:
                result[name] = ObjectID(
                    value[: SHA1.hex_length]
                )  # First SHA1 hex chars
        return result

    def get_peeled(self, name: Ref) -> ObjectID | None:
        """Return the cached peeled value of a ref, if available.

        Args:
            name: Name of the ref to peel
        Returns: The peeled value of the ref. If the ref is known not point to
            a tag, this will be the SHA the ref refers to. If the ref may point
            to a tag, but no cached information is available, None is returned.
        """
        refs = self._read_all_tables()
        ref_data = refs.get(name)

        if ref_data is None:
            return None

        value_type, value = ref_data
        if value_type == REF_VALUE_PEELED:
            # Return the peeled SHA (second 40 hex chars)
            return ObjectID(value[40:80])
        elif value_type == REF_VALUE_REF:
            # Known not to be peeled
            return ObjectID(value)
        else:
            # Symbolic ref or other - no peeled info
            return None

    def _generate_table_path(
        self,
        min_update_index: int | None = None,
        max_update_index: int | None = None,
    ) -> str:
        """Generate a new reftable file path."""
        if min_update_index is None or max_update_index is None:
            timestamp = int(time.time() * 1000000)
            min_idx = max_idx = timestamp
        else:
            min_idx = min_update_index
            max_idx = max_update_index

        hash_part = random.randint(0, 0xFFFFFFFF)
        table_name = f"0x{min_idx:016x}-0x{max_idx:016x}-{hash_part:08x}.ref"
        return os.path.join(self.reftable_dir, table_name)

    def _generate_merge_table_path(self, update_index: int) -> str:
        """Generate a unique path for an online merge result."""
        hash_part = random.randint(0, 0xFFFFFFFF)
        table_name = (
            f"merge-0x{update_index:016x}-{int(time.time() * 1000000):016x}"
            f"-{hash_part:08x}.ref"
        )
        return os.path.join(self.reftable_dir, table_name)

    @staticmethod
    def _raw_record_value(record: tuple[int, bytes] | None) -> bytes | None:
        """Return the raw Git-style value represented by a merged record."""
        if record is None:
            return None
        value_type, value = record
        if value_type == REF_VALUE_SYMREF:
            return SYMREF + value
        if value_type == REF_VALUE_PEELED:
            return value[: SHA1.hex_length]
        return value

    def _write_update_table_file(
        self,
        table_path: str,
        updates: Sequence[RefUpdate],
        update_index: int,
    ) -> None:
        """Write a durable reftable containing exactly ``updates``."""
        with open(table_path, "wb") as f:
            writer = ReftableWriter(
                f, auto_create_head=False, is_batch_operation=True
            )
            writer.min_update_index = update_index
            writer.max_update_index = update_index

            for update in updates:
                if update.value_type == REF_VALUE_REF:
                    writer.add_ref(update.name, update.value)
                elif update.value_type == REF_VALUE_SYMREF:
                    writer.add_symbolic_ref(update.name, update.value)
                elif update.value_type == REF_VALUE_DELETE:
                    writer.delete_ref(update.name)
                elif update.value_type == REF_VALUE_PEELED:
                    # ReftableWriter has no dedicated peeled helper; install the
                    # complete two-object value directly.
                    writer.refs[update.name] = (
                        REF_VALUE_PEELED,
                        update.value,
                    )
                    if update.name not in writer.refs_order:
                        writer.refs_order.append(update.name)
                else:
                    raise ValueError(
                        f"Unknown ref value type: {update.value_type}"
                    )

            writer.write()
            f.flush()
            os.fsync(f.fileno())

    def _commit_updates_locked(
        self,
        updates: Sequence[RefUpdate],
        *,
        update_index: int | None = None,
    ) -> str | None:
        """Commit updates as one immutable table and one atomic list swap.

        The caller must hold ``refs.lock`` (or be the only writer).  The
        table contains the complete batch, so readers either see the old
        ``tables.list`` or the new list with the complete batch appended.
        """
        if not updates:
            return None

        if update_index is None:
            update_index = self._get_next_update_index()

        final_path = self._generate_table_path(update_index, update_index)
        self._table_temp_counter += 1
        temporary_path = (
            f"{final_path}.tmp.{os.getpid()}.{self._table_temp_counter}"
        )
        try:
            self._write_update_table_file(temporary_path, updates, update_index)
            os.replace(temporary_path, final_path)

            table_name = os.path.basename(final_path)
            table_names = self._read_tables_list_names()
            if table_name not in table_names:
                table_names.append(table_name)
                self._write_tables_list_atomic(table_names)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_path)
            raise

        return final_path

    def _commit_updates(self, updates: Sequence[RefUpdate]) -> str | None:
        """Serialize and commit a batch of reference updates."""
        with self._file_lock("refs.lock", exclusive=True):
            return self._commit_updates_locked(updates)

    def rename_ref_prefix(
        self,
        source_prefix: str | bytes | Ref,
        target_prefix: str | bytes | Ref,
    ) -> GroupRenameResult:
        """Atomically rename all refs below one ``refs/heads/`` prefix.

        See :func:`rename_ref_prefix` for the full contract.
        """
        source = normalize_group_prefix(source_prefix)
        target = normalize_group_prefix(target_prefix)
        validate_rename_prefixes(source, target)

        with self._file_lock("refs.lock", exclusive=True):
            state = self._read_committed_state()
            source_names = {
                Ref(name) for name in state if bytes(name).startswith(source)
            }
            if not source_names:
                raise EmptyRefGroupError(
                    f"no references found under source prefix {source!r}"
                )

            mapping: dict[Ref, Ref] = {}
            for old_name in source_names:
                relative = bytes(old_name)[len(source) :]
                mapping[old_name] = Ref(target + relative)

            validate_rename_conflicts(state, source_names, mapping)

            updates: list[RefUpdate] = []
            moved: dict[bytes, bytes] = {}
            updated_symrefs: dict[bytes, tuple[bytes, bytes]] = {}

            for old_name in sorted(source_names):
                value_type, value = state[old_name]
                new_name = mapping[old_name]
                new_value = value
                if value_type == REF_VALUE_SYMREF:
                    # Rewrite only direct targets that are themselves moved
                    # names.  Unrelated targets, including dangling targets,
                    # are preserved byte-for-byte.
                    new_value = mapping.get(Ref(value), value)

                updates.append(
                    RefUpdate(bytes(old_name), REF_VALUE_DELETE, b"")
                )
                updates.append(
                    RefUpdate(bytes(new_name), value_type, new_value)
                )
                moved[bytes(old_name)] = bytes(new_name)

            for ref_name in sorted(state):
                if ref_name in source_names:
                    continue
                value_type, value = state[ref_name]
                if value_type != REF_VALUE_SYMREF:
                    continue
                new_target = mapping.get(Ref(value))
                if new_target is None:
                    continue
                updates.append(
                    RefUpdate(ref_name, REF_VALUE_SYMREF, bytes(new_target))
                )
                updated_symrefs[bytes(ref_name)] = (value, bytes(new_target))

            table_path = self._commit_updates_locked(updates)
            assert table_path is not None
            return GroupRenameResult(
                source_prefix=source,
                target_prefix=target,
                moved=moved,
                updated_symrefs=updated_symrefs,
                table_name=os.path.basename(table_path),
            )

    def merge_tables(self) -> ReftableMergeResult:
        """Online-merge the committed table stack into one snapshot table.

        The expensive read and encode phase runs without the commit lock, so
        rename and ordinary ref writes can commit while merging is in
        progress.  The final list swap is serialized with all other writes;
        tables added after the merge snapshot are retained as overlay tables.
        """
        with self._file_lock("merge.lock", exclusive=True):
            base_names = self._read_tables_list_names()
            if not base_names:
                return ReftableMergeResult(
                    table_name="",
                    reference_count=0,
                    merged_table_count=0,
                    deleted_table_count=0,
                    reclaimed_bytes=0,
                )

            base_state, max_index = self._read_state_for_table_names(base_names)
            merge_index = max_index + 1

            final_path = self._generate_merge_table_path(merge_index)
            temporary_path = f"{final_path}.tmp.{os.getpid()}.merge"
            updates = [
                RefUpdate(bytes(name), value_type, value)
                for name, (value_type, value) in sorted(base_state.items())
            ]
            self._write_update_table_file(temporary_path, updates, merge_index)

            with self._file_lock("refs.lock", exclusive=True):
                os.replace(temporary_path, final_path)
                current_names = self._read_tables_list_names()
                base_set = set(base_names)
                later_names = [
                    name for name in current_names if name not in base_set
                ]
                table_name = os.path.basename(final_path)
                new_names = [table_name] + later_names
                # Defensive de-duplication while preserving commit order.
                seen: set[str] = set()
                new_names = [
                    name
                    for name in new_names
                    if not (name in seen or seen.add(name))  # type: ignore[func-returns-value]
                ]
                self._write_tables_list_atomic(new_names)

            deleted_count = 0
            reclaimed_bytes = 0
            # Wait for any snapshot load that started against the old list
            # before unlinking tables incorporated into the merge.
            with self._file_lock("readers.lock", exclusive=True):
                for old_name in base_names:
                    old_path = os.path.join(self.reftable_dir, old_name)
                    try:
                        reclaimed_bytes += os.path.getsize(old_path)
                        os.remove(old_path)
                        deleted_count += 1
                    except FileNotFoundError:
                        continue
                self._fsync_directory(self.reftable_dir)

            return ReftableMergeResult(
                table_name=os.path.basename(final_path),
                reference_count=len(base_state),
                merged_table_count=len(base_names),
                deleted_table_count=deleted_count,
                reclaimed_bytes=reclaimed_bytes,
            )

    def compact_tables(self) -> ReftableMergeResult:
        """Alias for :meth:`merge_tables`."""
        return self.merge_tables()

    def merge_reftables(self) -> ReftableMergeResult:
        """Alias for :meth:`merge_tables`."""
        return self.merge_tables()

    def merge_reftable(self) -> ReftableMergeResult:
        """Alias for :meth:`merge_tables`."""
        return self.merge_tables()

    def open_read_transaction(self) -> ReftableReadTransaction:
        """Alias for :meth:`read_transaction`."""
        return self.read_transaction()

    def add_packed_refs(self, new_refs: Mapping[Ref, ObjectID | None]) -> None:
        """Add packed refs. Creates a new reftable file with all refs consolidated."""
        if not new_refs:
            return

        # Convert to bytes for internal use
        byte_refs = {bytes(k): bytes(v) if v else None for k, v in new_refs.items()}
        self._write_batch_updates(byte_refs)

    def _write_batch_updates(self, updates: Mapping[bytes, bytes | None]) -> None:
        """Write multiple ref updates to one atomic reftable commit."""
        if not updates:
            return

        commit_updates = [
            RefUpdate(
                refname,
                REF_VALUE_REF if value is not None else REF_VALUE_DELETE,
                bytes(value) if value is not None else b"",
            )
            for refname, value in updates.items()
        ]
        self._commit_updates(commit_updates)

    def set_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        new_ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Atomically set a direct ref if its current raw value equals old_ref."""
        self._check_refname(name)
        self._check_ref_value(new_ref)

        name_bytes = bytes(name)
        new_ref_bytes = bytes(new_ref)
        expected = bytes(old_ref) if old_ref is not None else None

        with self._file_lock("refs.lock", exclusive=True):
            state = self._read_committed_state()
            current = self._raw_record_value(state.get(Ref(name_bytes)))
            if expected is not None and current != expected:
                return False

            self._store_or_commit_locked(
                RefUpdate(name_bytes, REF_VALUE_REF, new_ref_bytes)
            )
        return True

    def add_if_new(
        self,
        name: Ref,
        ref: ObjectID,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Add a ref only if no live reference with that name exists."""
        self._check_refname(name)
        self._check_ref_value(ref)

        name_bytes = bytes(name)
        with self._file_lock("refs.lock", exclusive=True):
            state = self._read_committed_state()
            if Ref(name_bytes) in state:
                return False
            self._store_or_commit_locked(
                RefUpdate(name_bytes, REF_VALUE_REF, bytes(ref))
            )
        return True

    def remove_if_equals(
        self,
        name: Ref,
        old_ref: ObjectID | None,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> bool:
        """Delete a ref only if its current raw value equals ``old_ref``."""
        self._check_refname(name)

        name_bytes = bytes(name)
        expected = bytes(old_ref) if old_ref is not None else None

        with self._file_lock("refs.lock", exclusive=True):
            state = self._read_committed_state()
            current = self._raw_record_value(state.get(Ref(name_bytes)))
            if expected is not None and current != expected:
                return False

            self._store_or_commit_locked(
                RefUpdate(name_bytes, REF_VALUE_DELETE, b"")
            )
        return True

    def set_symbolic_ref(
        self,
        name: bytes,
        other: bytes,
        committer: bytes | None = None,
        timestamp: int | None = None,
        timezone: int | None = None,
        message: bytes | None = None,
    ) -> None:
        """Set a symbolic reference."""
        self._check_refname(Ref(bytes(name)))
        self._check_refname(Ref(bytes(other)))
        self._write_ref_update(bytes(name), REF_VALUE_SYMREF, bytes(other))

    def _store_or_commit_locked(self, update: RefUpdate) -> None:
        """Buffer an update in batch mode or commit while holding refs.lock."""
        if getattr(self, "_batch_mode", False):
            self._pending_updates.append(update)
        else:
            self._commit_updates_locked([update])

    def _write_ref_update(self, name: bytes, value_type: int, value: bytes) -> None:
        """Write a single ref update immediately or buffer it in batch mode."""
        # Check if we're in batch mode - if so, buffer for later
        if getattr(self, "_batch_mode", False):
            # Buffer the update for later batching using RefUpdate objects
            self._pending_updates.append(RefUpdate(name, value_type, value))
            return

        # Write immediately like Git does - one file per update
        self._write_single_ref_update(name, value_type, value)

    def _write_single_ref_update(
        self, name: bytes, value_type: int, value: bytes
    ) -> None:
        """Write one ref update through the serialized commit path."""
        self._commit_updates([RefUpdate(name, value_type, value)])

    def _flush_pending_updates(self) -> None:
        """Commit buffered updates as one atomic reftable batch.

        If a ref was updated several times inside one batch, only its final
        pending operation is recorded.  Symbolic target strings are preserved
        rather than eagerly following or collapsing their chains.
        """
        if not self._pending_updates:
            return

        latest: dict[bytes, RefUpdate] = {}
        order: list[bytes] = []
        for update in self._pending_updates:
            if update.name not in latest:
                order.append(update.name)
            latest[update.name] = update

        self._commit_updates([latest[name] for name in order])
        self._pending_updates.clear()

    def _process_pending_updates(
        self,
    ) -> tuple[tuple[bytes, int, bytes] | None, list[tuple[bytes, int, bytes]]]:
        """Process pending updates and return (head_update, other_updates)."""
        head_update = None
        other_updates = []

        # Process all RefUpdate objects
        for update in self._pending_updates:
            if update.name == b"HEAD":
                if update.value_type == REF_VALUE_SYMREF:
                    # Resolve symref chain like Git does (only for HEAD)
                    resolved_target = self._resolve_symref_chain(update.value)
                    head_update = (update.name, REF_VALUE_SYMREF, resolved_target)
                else:
                    head_update = (update.name, update.value_type, update.value)
            else:
                # Regular ref, symref, or deletion
                other_updates.append((update.name, update.value_type, update.value))

        return head_update, other_updates

    def _resolve_symref_chain(self, target: bytes) -> bytes:
        """Resolve a symbolic reference chain to its final target.

        Git limits symref chains to 5 levels to prevent infinite loops.
        This method follows the chain until it finds a non-symbolic ref
        or hits the depth limit.

        Args:
            target: The initial target of a symbolic reference

        Returns:
            The final target after resolving all symbolic references
        """
        visited = set()
        current = target

        # Follow the chain up to 5 levels deep (Git's limit)
        for _ in range(MAX_SYMREF_DEPTH):
            if current in visited:
                # Circular reference, return current
                break
            visited.add(current)

            # Check if current target is also a symref in pending updates
            found_symref = False
            for update in self._pending_updates:
                if update.name == current and update.value_type == REF_VALUE_SYMREF:
                    current = update.value
                    found_symref = True
                    break

            if not found_symref:
                # Not a symref, this is the final target
                break

        return current

    def _apply_batch_updates(
        self,
        all_refs: dict[bytes, tuple[int, bytes]],
        other_updates: list[tuple[bytes, int, bytes]],
        head_update: tuple[bytes, int, bytes] | None,
        batch_update_index: int,
    ) -> None:
        """Apply batch updates to the refs dict and update indices."""
        # Process all updates and assign the SAME update index to all refs in batch
        for name, value_type, value in other_updates:
            if value_type == REF_VALUE_DELETE:
                all_refs.pop(name, None)
                # Deletion still gets recorded with the batch index
                self._ref_update_indices[name] = batch_update_index
            else:
                all_refs[name] = (value_type, value)
                # All refs in batch get the same update index
                self._ref_update_indices[name] = batch_update_index

        # Process HEAD update with same batch index
        if head_update:
            name, value_type, value = head_update
            if value_type == REF_VALUE_DELETE:
                all_refs.pop(name, None)
                self._ref_update_indices[name] = batch_update_index
            else:
                all_refs[name] = (value_type, value)
                self._ref_update_indices[name] = batch_update_index

    def _write_batch_file(
        self, all_refs: dict[bytes, tuple[int, bytes]], batch_update_index: int
    ) -> list[str]:
        """Write all refs to a single batch file and return created filenames."""
        # All refs in batch have same update index
        table_path = self._generate_table_path(batch_update_index, batch_update_index)
        with open(table_path, "wb") as f:
            writer = ReftableWriter(f, auto_create_head=False, is_batch_operation=True)
            writer.min_update_index = batch_update_index
            writer.max_update_index = batch_update_index

            # Add all refs in sorted order
            writer.refs_order = sorted(all_refs.keys())
            # Git typically puts HEAD first if present
            if b"HEAD" in writer.refs_order:
                writer.refs_order.remove(b"HEAD")
                writer.refs_order.insert(0, b"HEAD")

            for refname in writer.refs_order:
                value_type, value = all_refs[refname]
                writer.refs[refname] = (value_type, value)

            # Pass the update indices to the writer
            writer._ref_update_indices = {  # type: ignore[attr-defined]
                name: batch_update_index for name in all_refs.keys()
            }
            writer.write()

        return [os.path.basename(table_path)]

    def batch_update(self) -> "_ReftableBatchContext":
        """Context manager for batching multiple ref updates into a single reftable."""
        return _ReftableBatchContext(self)

    def remove_packed_ref(self, name: bytes) -> None:
        """Remove a packed ref. Creates a deletion record."""
        self._write_ref_update(name, REF_VALUE_DELETE, b"")

    def _compact_tables_list(self, new_table_name: str) -> None:
        """Atomically replace tables.list with one consolidated table."""
        with self._file_lock("refs.lock", exclusive=True):
            self._write_tables_list_atomic([new_table_name])

    def _update_tables_list(self) -> None:
        """Reconcile ``tables.list`` with complete ``.ref`` basenames.

        This is retained for callers that created table files directly.  Normal
        Dulwich writes publish their table through :meth:`_commit_updates`,
        which maintains the list incrementally and atomically.
        """
        with self._file_lock("refs.lock", exclusive=True):
            table_names = self._read_tables_list_names()
            listed = set(table_names)
            extra_names = sorted(
                name
                for name in os.listdir(self.reftable_dir)
                if name.endswith(".ref") and name not in listed
            )
            for name in extra_names:
                self._validate_table_name(name)
            self._write_tables_list_atomic(table_names + extra_names)


def _as_reftable_container(
    repository: str | bytes | os.PathLike[str] | ReftableRefsContainer,
) -> ReftableRefsContainer:
    """Return a :class:`ReftableRefsContainer` for a path or container.

    The accepted path is normally the bare repository git directory (the
    directory containing ``reftable/``).  A path directly naming the
    ``reftable/`` directory is also accepted for convenience.
    """
    if isinstance(repository, ReftableRefsContainer):
        return repository

    # Dulwich Repo objects expose their refs container as ``repo.refs``.
    refs = getattr(repository, "refs", None)
    if isinstance(refs, ReftableRefsContainer):
        return refs

    repository_path = os.fspath(repository)
    if os.path.isdir(os.path.join(repository_path, "reftable")):
        git_dir = repository_path
    else:
        normalized = os.path.normpath(repository_path)
        if os.path.basename(normalized) == "reftable" and os.path.isfile(
            os.path.join(repository_path, "tables.list")
        ):
            git_dir = os.path.dirname(normalized)
        else:
            git_dir = repository_path

    return ReftableRefsContainer(git_dir)


def rename_ref_prefix(
    repository: str | bytes | os.PathLike[str] | ReftableRefsContainer,
    source_prefix: str | bytes | Ref,
    target_prefix: str | bytes | Ref,
) -> GroupRenameResult:
    """Rename a whole ``refs/heads/`` prefix group in a local bare reftable.

    Args:
        repository: Path to the bare repository's git directory (the directory
            containing ``reftable/``), an existing
            :class:`ReftableRefsContainer`, or a Dulwich ``Repo``.
        source_prefix: Source prefix ending in ``/``, e.g.
            ``b"refs/heads/trial/"``.
        target_prefix: Non-containing destination prefix ending in ``/``,
            e.g. ``b"refs/heads/release/"``.

    Returns:
        A :class:`GroupRenameResult` describing moved names and rewritten
        symbolic aliases.

    Raises:
        InvalidRefPrefixError: A prefix is outside ``refs/heads/``, malformed,
            missing its trailing slash, or the prefixes contain each other.
        EmptyRefGroupError: No live reference is below the source prefix.
        RefNameConflictError: A destination is exact or parent/child
            conflicting with another reference.
    """
    container = _as_reftable_container(repository)
    return container.rename_ref_prefix(source_prefix, target_prefix)


# Descriptive aliases for callers that prefer a group-oriented name.
rename_ref_group = rename_ref_prefix
rename_prefixed_refs = rename_ref_prefix
rename_prefix = rename_ref_prefix
rename_refs_by_prefix = rename_ref_prefix
rename_ref_prefixes = rename_ref_prefix
rename_reftable_group = rename_ref_prefix
move_ref_prefix = rename_ref_prefix

# A shorter name for the snapshot transaction type.
RefReadTransaction = ReftableReadTransaction
ReftableTransaction = ReftableReadTransaction


def compact_reftable_tables(
    repository: str | bytes | os.PathLike[str] | ReftableRefsContainer,
) -> ReftableMergeResult:
    """Online-merge the reftable stack and reclaim incorporated old tables."""
    container = _as_reftable_container(repository)
    return container.merge_tables()


merge_reftable_tables = compact_reftable_tables
merge_reftables = compact_reftable_tables
merge_reftable = compact_reftable_tables
compact_reftable = compact_reftable_tables
compact_reftables = compact_reftable_tables


def read_reftable_transaction(
    repository: str | bytes | os.PathLike[str] | ReftableRefsContainer,
) -> ReftableReadTransaction:
    """Open a stable read-only transaction for a local reftable repository."""
    container = _as_reftable_container(repository)
    return container.read_transaction()
