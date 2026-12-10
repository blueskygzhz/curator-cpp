#ifndef CURATOR_BACKENDS_JOB_PARTITION_H
#define CURATOR_BACKENDS_JOB_PARTITION_H

// File partitioning for curator-ray jobs: a C++ port of partitioning.py from tools/curator_ray
// (removed; last present at commit 901585e). Grouping rules, the dask-style blocksize parser and
// the error and warning texts follow the Python module, so the same input produces the same
// partitions in the same order.

#include <string>
#include <vector>

namespace curator {

// The grouping options as the CLI passes them. partition_files() takes at most one of them.
struct JobPartitionOptions {
    bool has_files_per_partition = false;
    long long files_per_partition = 0;
    bool has_blocksize = false;
    std::string blocksize;
};

// list_files(): every file under `root` (recursive) whose name ends in .jsonl, .json or
// .parquet (case-insensitive), sorted by path. Directories that are symlinks are not
// descended into; a missing root yields no files.
std::vector<std::string> list_job_files(const std::string& root);

// parse_partition_blocksize(): partitioning.py's parse_bytes_string_to_int: "512MB", "128MiB",
// "1024", "1.5GB". Binary multiples for KB/MB/GB as well as KiB/MiB/GiB (unlike the decimal
// dask port in utils/file_utils.h), case-insensitive, spaces ignored. Errors carry the
// CPython messages: std::invalid_argument for ValueError, std::overflow_error for OverflowError.
long long parse_partition_blocksize(const std::string& text);

// partition_files(): groups the files under `root`.
//  * files_per_partition (when non-zero) chunks the path-sorted files;
//  * else a non-empty blocksize packs the size-sorted files greedily;
//  * else one file per partition.
// Throws std::invalid_argument when both grouping options are set. `warnings` receives the
// per-partition safeguard lines for partitions above 512 MiB (the caller prints them to stderr).
std::vector<std::vector<std::string>> partition_files(const std::string& root,
                                                      const JobPartitionOptions& options,
                                                      std::vector<std::string>* warnings);

}  // namespace curator

#endif
