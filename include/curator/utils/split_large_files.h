#ifndef CURATOR_UTILS_SPLIT_LARGE_FILES_H
#define CURATOR_UTILS_SPLIT_LARGE_FILES_H

// Port of nemo_curator/utils/split_large_files.py: split_jsonl_file_by_size for local paths.
// Output shards are named "<basename>_<index><ext>" in output_path (the same naming and the same
// chunking rules as upstream). Records are never split: a line larger than the target becomes a
// shard of its own.

#include <string>

namespace curator {

// target_size_mb may be fractional, as in upstream (target_size_bytes = mb * 1024 * 1024).
// Throws std::runtime_error when the input cannot be read or an output cannot be written.
void split_jsonl_file_by_size(const std::string& input_file, const std::string& output_path,
                              double target_size_mb);

}  // namespace curator

#endif
