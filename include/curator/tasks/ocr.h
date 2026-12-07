#ifndef CURATOR_TASKS_OCR_H
#define CURATOR_TASKS_OCR_H

#include <string>
#include <utility>
#include <vector>

#include "curator/backends/utils.h"

namespace curator {

// Port of nemo_curator/tasks/ocr.py OCRDenseItem (the OCRData container that
// subclasses ImageTaskData is not ported). Coordinates are normalized 0-1000.
// Optional fields are carried as raw JSON fragments so round-trips preserve
// values exactly.
//
// Documented deviations:
//   - bbox keeps at most 4 raw elements (upstream keeps arbitrary lists and only
//     fails in join on a bad shape); non-numeric coordinates throw here;
//   - text_content uses Python truthiness of the decoded value ("" for null,
//     false, numeric zero, and empty containers).

struct OcrCoord {
    std::string fragment = "0";  // raw JSON spelling, rendered as-is.
    double value = 0.0;          // parsed for join's min/max.
    bool is_int = true;
};

struct OCRDenseItem {
    OcrCoord bbox[4];
    std::string text_content;
    bool has_quad = false;
    std::string quad;  // raw JSON fragment.
    std::string valid_fragment = "true";  // raw JSON value; upstream keeps 0/"false" as-is.
    bool has_bbox_match = false;
    std::string bbox_match;  // raw JSON fragment.
    bool has_text_errors = false;
    std::string text_errors;  // raw JSON fragment.

    // from_dict(): bbox_2d absent/invalid shape -> [0,0,0,0]; text_content is
    // str(value) or "" when the value is falsy; valid defaults to True; the
    // scoring fields pass through when present.
    static OCRDenseItem from_dict(const JsonMap& data);
    // join(): union of bboxes and separator-joined text; empty input yields an
    // invalid empty item with bbox [0,0,0,0] (upstream returns valid=False).
    static OCRDenseItem join(const std::vector<OCRDenseItem>& items,
                             const std::string& separator);

    std::string to_dict_json() const;
};

}  // namespace curator

#endif  // CURATOR_TASKS_OCR_H
