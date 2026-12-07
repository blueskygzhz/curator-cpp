#include "curator/stages/text/models/utils.h"

#include "curator/python_semantics.h"

namespace curator {
namespace {

const std::string& input_id_field_storage() {
    static const std::string value = "input_ids";
    return value;
}
const std::string& attention_mask_field_storage() {
    static const std::string value = "attention_mask";
    return value;
}
const std::string& seq_order_field_storage() {
    static const std::string value = "_curator_seq_order";
    return value;
}
const std::string& token_length_field_storage() {
    static const std::string value = "_curator_token_length";
    return value;
}

}  // namespace

const std::string& input_id_field() { return input_id_field_storage(); }
const std::string& attention_mask_field() { return attention_mask_field_storage(); }
const std::string& seq_order_field() { return seq_order_field_storage(); }
const std::string& token_length_field() { return token_length_field_storage(); }

std::string format_name_with_suffix(const std::string& model_identifier,
                                    const std::string& suffix) {
    const std::size_t slash = model_identifier.find_last_of('/');
    const std::string last = slash == std::string::npos
                                 ? model_identifier
                                 : model_identifier.substr(slash + 1);
    std::string replaced;
    replaced.reserve(last.size());
    for (const char c : last) {
        replaced.push_back(c == '-' ? '_' : c);
    }
    return python_lower(replaced) + suffix;
}

}  // namespace curator
