#ifndef CURATOR_BACKENDS_PARTITION_H
#define CURATOR_BACKENDS_PARTITION_H

// File partitioning for the Ray backend — the C++ counterpart of upstream
// FilePartitioningStage (--files-per-partition / --blocksize). Kept free of any
// Ray dependency so it compiles into the C++11 curator library and is covered by
// the ordinary test suite; the Ray orchestration lives in backends/ray.h.

#include <cstddef>
#include <string>
#include <vector>

namespace curator {

// Consecutive chunks of `count` files (the last chunk may be shorter). A count
// of 0 would loop forever upstream too, so it is rejected.
std::vector<std::vector<std::string>> partition_files_by_count(
    const std::vector<std::string>& files, std::size_t count);

// Sorted-smallest-first packing: a partition is closed before adding a file that
// would push it past `blocksize` bytes, so every partition stays within the
// limit except a single file larger than it. Mirrors upstream semantics.
std::vector<std::vector<std::string>> partition_files_by_size(std::vector<std::string> files,
                                                              long long blocksize);

// Blocksize text as accepted upstream: an optional binary/decimal suffix
// (b, kb, mb, gb, kib, mib, gib, case-insensitive) or a plain byte count.
long long parse_blocksize(const std::string& text);

}  // namespace curator

#endif
