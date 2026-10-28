## Fixing missing <cstdint> for RocksDB on GCC 15

Issue: GCC 15's libstdc++ headers no longer include cstdint transitively, so now older versions of rocksdb
fail to compile. Just linking in libstdc++.so won't work as the issue is not a missing symbol, but a missing type
(compilation fails before the linker runs).
So we need to somehow include the header/typedef in rocksdb.

1. By applying `-include,cstdint` to some/all files:
bazel has `per_file_copt` build option that will pass specified compiler options to the compiler for files included (or excluded) by the regex.
2. By bumping up rocksdb version. Won't work (easily), bazel registry has only three versions, the only higher than ours is 11.8.1 and it requires Bazel >= 8 (plus some other higher deps, like googletest).
3. `single_version_override`: applies patches to code, ugly. Might work as only one file is impacted.

Choosen option: 1.
