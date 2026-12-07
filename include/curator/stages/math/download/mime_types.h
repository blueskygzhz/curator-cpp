#ifndef CURATOR_STAGES_MATH_DOWNLOAD_MIME_TYPES_H
#define CURATOR_STAGES_MATH_DOWNLOAD_MIME_TYPES_H

#include <set>
#include <string>

namespace curator {

// Port of nemo_curator/stages/math/download/mime_types.py: the four MIME type
// collections used by math/download/extract.py to decide whether a downloaded
// document needs HTML extraction. Upstream declares them as set[str]; the
// returned std::set mirrors the membership semantics (iteration order is
// sorted here, arbitrary upstream).

// MIME types from HTTP headers that indicate text content (no extraction needed).
const std::set<std::string>& text_mime_types();
// MIME types from HTTP headers that indicate HTML content (needs extraction).
const std::set<std::string>& html_mime_types();
// Magic MIME types (from libmagic) that indicate text content.
const std::set<std::string>& text_magic_types();
// Magic MIME types (from libmagic) that indicate HTML content.
const std::set<std::string>& html_magic_types();

}  // namespace curator

#endif  // CURATOR_STAGES_MATH_DOWNLOAD_MIME_TYPES_H
