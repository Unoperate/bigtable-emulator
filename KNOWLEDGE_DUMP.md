## Fixing missing <cstdint> for RocksDB on GCC 15

Issue: GCC 15's libstdc++ headers no longer include cstdint transitively, so now older versions of rocksdb
fail to compile. Just linking in libstdc++.so won't work as the issue is not a missing symbol, but a missing type
(compilation fails before the linker runs).
So we need to somehow include the header/typedef in rocksdb.

Broken headers in RocksDB 9.11.2:
- `db/blob/blob_file_meta.h`
- `include/rocksdb/trace_record.h`
- `include/rocksdb/trace_record_result.h`
- `include/rocksdb/write_batch_base.h`

Source files that fail to compile because of them:
- `db/blob/blob_file_meta.cc`
- `db/write_batch_base.cc`
- `trace_replay/trace_record.cc`
- `trace_replay/trace_record_result.cc`

1. By applying `-include,cstdint` to some/all files:
bazel has `per_file_copt` build option that will pass specified compiler options to the compiler for files included (or excluded) by the regex.
The regex is matched against the source file of a compile action, so it must point at the `.cc` files, not at the broken headers.
2. By bumping up rocksdb version. Won't work (easily), bazel registry has only three versions, the only higher than ours is 11.8.1 and it requires Bazel >= 8 (plus some other higher deps, like googletest).
3. `single_version_override`: applies patches to code, ugly. Would require patching all four broken headers.

Chosen option: 1, with the four failing `.cc` files hardcoded in `.bazelrc`.
The paths contain the repo directory name `rocksdb~`, which Bazel 8 renames to `rocksdb+`. When migrating to Bazel 8,
update the paths, otherwise the flag silently matches nothing and the build breaks again.

The public headers `rocksdb/trace_record.h`, `rocksdb/trace_record_result.h` and `rocksdb/write_batch_base.h` do not compile on their own with GCC 15.
The flag only covers the four RocksDB `.cc` files, so including one of these headers directly in emulator code will fail unless `<cstdint>` is included before it.
