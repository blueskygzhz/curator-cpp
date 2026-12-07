#ifndef CURATOR_STAGES_TEXT_MODELS_UTILS_H
#define CURATOR_STAGES_TEXT_MODELS_UTILS_H

#include <string>

namespace curator {

// Port of nemo_curator/stages/text/models/utils.py pure pieces. The module's
// torch-based helpers (clip_tokens) and its RAPIDS env setup are not ported;
// the module imports torch at load time upstream, so the parity shim execs the
// extracted function only.

// Field-name constants added to tokenized batches.
const std::string& input_id_field();
const std::string& attention_mask_field();
const std::string& seq_order_field();
const std::string& token_length_field();

// format_name_with_suffix(): the last "/" segment with "-" replaced by "_",
// lowercased (Python str.lower), plus the suffix.
std::string format_name_with_suffix(const std::string& model_identifier,
                                    const std::string& suffix = "_classifier");

}  // namespace curator

#endif  // CURATOR_STAGES_TEXT_MODELS_UTILS_H
