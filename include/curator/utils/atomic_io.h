#ifndef CURATOR_UTILS_ATOMIC_IO_H
#define CURATOR_UTILS_ATOMIC_IO_H

// Port of nemo_curator/utils/atomic_io.py: crash-safe JSON writes used by the checkpoint
// metadata (completion manifests, run.json, failed-task markers).

#include <string>

namespace curator {

// fsync_directory: flush directory metadata to disk; best-effort wrapper ignores unsupported
// filesystems (most share suites do, as upstream does).
void fsync_directory(const std::string& path);

// write_text_atomically: write `text` verbatim to a fsynced temp file beside `path`, then rename.
void write_text_atomically(const std::string& path, const std::string& text);

// write_json_atomically: write `payload` plus a trailing newline to a fsynced temp file beside `path`, then rename.
void write_json_atomically(const std::string& path, const std::string& payload);

// write_json_atomically_if_absent: like write_json_atomically, but never replaces an existing
// file; returns true when this call created it.
bool write_json_atomically_if_absent(const std::string& path, const std::string& payload);

}  // namespace curator

#endif
