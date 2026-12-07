#ifndef CURATOR_STAGES_MATH_MODIFIERS_MERGE_CHUNKS_H
#define CURATOR_STAGES_MATH_MODIFIERS_MERGE_CHUNKS_H

#include <string>
#include <vector>

#include "curator/tasks/document.h"

namespace curator {

// Port of nemo_curator/stages/math/modifiers/merge_chunks.py ChunkMergeStage.process:
// deduplicates rows by (groupby_columns, chunk_id) keeping the first occurrence,
// drops rows whose text is null/empty/newline-only or matches a no-content marker,
// sorts by (groupby_columns, chunk_id), then merges each group into one row —
// concat'ing the text columns (pandas .astype(str), joined with `separator`),
// summing the sum columns (NaN-skipping, like pandas), taking the first non-null
// value for every other column — and finally drops merged rows whose text is
// empty/newline-only or longer than max_text_length (Python len, i.e. code points).
// Operates on the port's JSONL DocumentBatch; `columns` supplies the upstream
// batch column order. Empty vectors select the upstream constructor defaults.
//
// Documented deviations:
//   - a sum column containing any null or non-integer yields the float sum rendered
//     with Python float repr (pandas promotes to float64 when NaN is present);
//   - "first" aggregation takes the first non-null value, matching pandas.

struct ChunkMergeStage {
    std::string text_field = "cleaned_text";
    bool has_raw_text_field = true;
    std::string raw_text_field = "text";
    std::string chunk_id_field = "chunk_id";
    std::vector<std::string> groupby_columns;     // empty -> {"url"}
    std::vector<std::string> no_content_markers;  // empty -> the two upstream defaults
    std::vector<std::string> sum_columns;         // empty -> {"num_generated_tokens", "num_input_tokens"}
    long long max_text_length = 900000;
    std::string separator = "\n";

    DocumentBatch process(const DocumentBatch& batch,
                          const std::vector<std::string>& columns) const;
};

}  // namespace curator

#endif  // CURATOR_STAGES_MATH_MODIFIERS_MERGE_CHUNKS_H
