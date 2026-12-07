#ifndef CURATOR_STAGES_TEXT_MODULES_H
#define CURATOR_STAGES_TEXT_MODULES_H

#include <string>
#include <vector>

#include "curator/tasks/document.h"

namespace curator {

// Ports of the pandas stages in upstream nemo_curator/stages/text/modules/. They operate on
// the port's JSONL DocumentBatch (records of JSON fragments; absent entries are nulls).
// Upstream batch column order is supplied explicitly via `columns` because JSONL records do
// not carry it. Documented deviations:
//   - sort_values(segment_id) uses a stable sort; pandas defaults to quicksort, so ties on
//     duplicate segment_ids within a document may order differently upstream.
// groupby(document_id) mirrors pandas dropna=True (null ids dropped) and its mixed-key
// ordering (numbers before strings, no error); a mixed single-column segment_id sort raises
// the pandas "'<' not supported" TypeError like upstream.

// modules/splitter.py DocumentSplitter: split text on the literal separator, one output row
// per segment with a per-document segment id. Null or non-string text yields a single
// unchanged row (pandas keeps NaN as a one-row segment).
struct DocumentSplitter {
    std::string separator;
    std::string text_field = "text";
    std::string segment_id_field = "segment_id";

    DocumentBatch process(const DocumentBatch& batch, const std::vector<std::string>& columns) const;
};

// modules/joiner.py DocumentJoiner: inverse of DocumentSplitter. The no-max_length path
// mirrors groupby(document_id, as_index=False).agg({text: separator.join of str(),
// others: "first"}); the max_length path mirrors the upstream accumulator, including
// renumbering segment ids per document and committing non-string texts as their raw
// values (concatenating them raises the Python TypeError). Missing columns raise the
// pandas KeyError (message is str(KeyError), the field repr). __post_init__ validation
// messages are preserved exactly.
struct DocumentJoiner {
    std::string separator = "\n\n";
    std::string text_field = "text";
    std::string segment_id_field = "segment_id";
    std::string document_id_field = "id";
    bool drop_segment_id_field = true;
    bool has_max_length = false;
    long long max_length = 0;
    bool has_length_field = false;
    std::string length_field;

    DocumentBatch process(const DocumentBatch& batch, const std::vector<std::string>& columns) const;
};

// modules/add_id.py AddId: the generated ids f"{prefix}_{i}" with
// prefix = "<id_prefix>_<task_id>" when an id prefix is set, else task_id.
// Throws std::invalid_argument with the upstream message when the column exists and
// overwrite is false.
struct AddId {
    std::string id_field;
    bool has_id_prefix = false;
    std::string id_prefix;
    bool overwrite = false;

    std::vector<std::string> make_ids(const std::vector<std::string>& batch_columns,
                                      std::size_t row_count, const std::string& task_id) const;
};

}  // namespace curator

#endif
