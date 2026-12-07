#ifndef CURATOR_STAGES_INTERLEAVED_FILTER_IMAGE_TO_TEXT_RATIO_H
#define CURATOR_STAGES_INTERLEAVED_FILTER_IMAGE_TO_TEXT_RATIO_H

#include <string>
#include <vector>

#include "curator/tasks/document.h"

namespace curator {

// Port of nemo_curator/stages/interleaved/filter/image_to_text_ratio_filter.py
// InterleavedImageToTextRatioFilterStage.content_keep_mask. Groups rows by
// "sample_id" (rows with a null sample_id are dropped by the upstream groupby
// and therefore keep True via fillna), counts image rows (modality == "image"),
// sums len(str(text).split()) over text rows, and keeps a sample when
// image_count / max(text_word_count, 1) is within [min_ratio, max_ratio].
// When no row carries "sample_id" (column absent upstream) every row is kept.
// Defaults: min_ratio 0.0, max_ratio infinity (keep everything).

struct InterleavedImageToTextRatioFilterStage {
    double min_ratio = 0.0;
    bool has_max_ratio = false;  // upstream default float("inf").
    double max_ratio = 0.0;

    std::vector<bool> content_keep_mask(const std::vector<DocumentBatch::Record>& rows,
                                        const std::vector<std::string>& columns) const;
};

}  // namespace curator

#endif  // CURATOR_STAGES_INTERLEAVED_FILTER_IMAGE_TO_TEXT_RATIO_H
