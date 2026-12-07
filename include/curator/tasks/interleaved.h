#ifndef CURATOR_TASKS_INTERLEAVED_H
#define CURATOR_TASKS_INTERLEAVED_H

#include <string>

namespace curator {

// ---- tasks/interleaved.py ------------------------------------------------------------------
// SourceRef locator semantics of InterleavedBatch.build_source_ref / parse_source_ref.
// A field is "null" unless its has_* flag is set.

struct SourceRef {
    bool has_path = false;
    bool has_member = false;
    bool has_byte_offset = false;
    bool has_byte_size = false;
    bool has_frame_index = false;
    std::string path;
    std::string member;
    long long byte_offset = 0;
    long long byte_size = 0;
    long long frame_index = 0;
};

// json.dumps(ref, ensure_ascii=True) with Python default separators (", ", ": ").
// frame_index is omitted entirely unless has_frame_index is set; the other four keys are
// always present (null when unset), matching the upstream dict layout.
std::string build_source_ref(const SourceRef& ref);

// parse_source_ref: empty input yields the all-null locator; non-object JSON raises
// std::invalid_argument("source_ref must decode to a JSON object") like upstream TypeError.
SourceRef parse_source_ref(const std::string& text);

}  // namespace curator

#endif
