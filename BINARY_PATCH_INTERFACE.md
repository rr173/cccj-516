# Streaming Git binary-patch → tree interface

`dulwich.binary_patch` applies a standard `git diff --binary` patch directly
onto a tree that already exists in a SHA-1 **bare** repository, and returns
the id of the new root tree.  It is the object-store-only counterpart of
`dulwich.patch.apply_patches` (which needs a working tree and an index and
raises `NoIndexPresent` in a bare repository).

The implementation is streaming, uses only the Python standard library plus
Dulwich, spawns no subprocesses, and never checks out files, writes an index,
or moves a ref/branch.

## Python API

```python
from dulwich.binary_patch import apply_binary_patch  # or: import binary_patch

tree_id: str = apply_binary_patch(
    repo="/srv/artifacts/objects.git",   # bare repo path, Repo, or ObjectStore
    patch=upload_stream,                 # binary file-like / pipe / bytes / path
    base_tree="e66b8151972976c0c3650fcaa05c5ecc35d1d949",
)
# tree_id is a 40-hex SHA-1 readable immediately from the same bare repo.
```

`patch` is consumed once with `readline()`/`read()` and is never seeked.  A
real OS pipe, an open `rb` file, `io.BytesIO`, `bytes`, or a filesystem path
are accepted.  `base_tree` may be a hex `str`, 40 ASCII hex bytes, or 20 raw
bytes; a commit id is resolved to its tree.

For the change list and object count use
`apply_binary_patch_detailed(...) -> PatchApplyResult(tree, changes,
objects_written)`.

Import surfaces provided:

* `dulwich.binary_patch` (the implementation module),
* top-level `binary_patch` (re-export shim, works with `PYTHONPATH=/workspace`
  or from `/workspace`),
* top-level `git_binary_patch` (same API under an explicit name),
* aliases `apply_git_binary_patch`, `apply_binary_patch_to_tree`,
  `apply_patch_to_tree`, `apply_tree_patch`.

## Command line

```bash
python3 /workspace/apply_binary_patch.py \
    --repo /srv/artifacts/objects.git \
    --base-tree e66b8151972976c0c3650fcaa05c5ecc35d1d949 \
    upload.patch
cat upload.patch | python3 /workspace/apply_binary_patch.py \
    --repo ... --base-tree ... -
# prints the new tree id on stdout
```

Exit codes: `0` success; `2` `PatchCorruptError`; `3` `BaseTreeMismatch`;
`4` unsupported patch construct; `5` other interface/repository error;
`1` unexpected error.

## Semantics

* One upload may contain many ordinary regular files: additions,
  modifications (full `literal` content or Git `delta` instructions) and
  deletions, nested paths, and `100644`/`100755` execution bits from
  `old mode`/`new mode`/`new file mode`/`deleted file mode` and `index`
  mode fields.  Unmodified paths keep their existing tree entries.
* Each file section's forward fragment is applied to the verified base blob;
  the optional reverse fragment (`git diff --binary` emits both directions)
  is decoded and cross-checked against the base/new blob ids.
* Tree objects are rebuilt bottom-up with Git's exact entry ordering
  (directories sort with an implicit `/`), so the returned root id equals
  `git apply` + `git write-tree` for every Git-applicable input (verified by
  the test suite and randomized equivalence runs).

## Error contract

* `PatchCorruptError` — truncated base85/zlib data (including a truncated
  final file), a decoded length disagreeing with the `literal`/`delta`
  header, invalid base85/zlib/delta encoding, or a delta copy whose range
  falls outside the original file.
* `BaseTreeMismatch` — the patch is structurally complete but its pre-image
  object id or mode does not match the entry in the specified base tree, the
  path is absent/present contrary to the add/delete headers, or the base
  tree id does not exist.
* `PatchUnsupportedError` — e.g. a `Binary files differ` marker without
  actual binary patch data.

## Atomicity and memory

All new blobs/trees are written into a temporary staging directory
(`<repo>/.gbp-stage-<pid>-<rand>/objects`, same filesystem as the real
`objects/`).  The upload is parsed and applied completely before anything is
published; publication is a hard-link of the content-addressed loose objects
into `objects/xx/yyy`.  Any rejection removes the staging directory (and
rolls back links created during a failed publish), so the real object store
never keeps a subset of the new objects and the same process can immediately
serve another upload.

Data flows through fixed-size (1 MiB) buffers: patch lines are at most a few
dozen bytes, base85/zlib chunks are streamed, result blobs are spooled and
re-compressed incrementally, and delta source reads are chunked with explicit
bounds checks.  A measured 100 MiB incompressible artifact added together
with a small modification in one 135 MiB patch produced a correct oracle tree
in ~23 s with a peak resident-memory increment of ~4 MiB over the waiting
process baseline (budget 64 MiB).

## Tests

```bash
PYTHONPATH=/workspace python3 -m unittest tests.test_binary_patch -v
```

The suite builds real repositories and `git diff --binary` patches and
compares the returned tree id against `git apply` + `git write-tree`, plus
corruption, mismatch, atomicity, reuse, pipe/bytes/path inputs and CLI
behaviour.  A separate randomized 24-case equivalence driver lives in the
verification scratch area.
