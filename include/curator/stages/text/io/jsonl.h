#ifndef CURATOR_STAGES_TEXT_IO_JSONL_H
#define CURATOR_STAGES_TEXT_IO_JSONL_H

#include "curator/backends/local.h"
#include "curator/tasks/document.h"

namespace curator {

// JSON string codec used by the io layer (compact escaping; force_ascii matches the CLI flag).
std::string decode_json_string(const std::string& json);
std::string encode_json_string(const std::string& text);
// Typed-fragment decoding helpers for locator fields such as tasks source_ref.
DocumentBatch::Record decode_json_object(const std::string& json);
std::vector<std::string> decode_json_array(const std::string& json);

DocumentBatch read_jsonl(std::istream& input);
DocumentBatch read_jsonl(std::istream& input, const std::vector<std::string>& fields,
                         std::ostream* diagnostics = nullptr);
DocumentBatch read_jsonl_files(const std::vector<std::string>& paths);
DocumentBatch read_jsonl_files(const std::vector<std::string>& paths, const std::vector<std::string>& fields,
                               std::ostream* diagnostics = nullptr);
void write_jsonl(const DocumentBatch& batch, std::ostream& output);
void write_jsonl(const DocumentBatch& batch, std::ostream& output,
                 const std::vector<std::string>& fields, bool force_ascii = false);
// pandas DataFrame dtype inference over a decoded batch (see the .cc for the rules):
// float64-promoted numeric columns rewrite int fragments to float spellings.
void unify_batch_column_types(DocumentBatch& batch);
DocumentBatch read_jsonl_allow_empty(std::istream& input);

class JsonlReader {
public:
    JsonlReader(std::istream& input, const std::string& text_field);
    bool read(Document& document);

private:
    std::istream& input_;
    const std::string& text_field_;
    std::size_t line_number_;
};

}  // namespace curator

#endif
