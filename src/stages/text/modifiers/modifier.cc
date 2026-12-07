// Port of the pure normalization helpers of upstream
// nemo_curator/stages/text/modifiers/modifier.py.

#include "curator/stages/text/modifiers/modifier.h"

#include <stdexcept>

namespace curator {

std::string get_modifier_stage_name(const std::vector<ModifierDesc>& modifiers) {
    if (modifiers.size() == 1) {
        return modifiers[0].name;
    }
    std::string out = "modifier_chain_of_";
    for (std::size_t i = 0; i < modifiers.size(); ++i) {
        if (i) {
            out.push_back('_');
        }
        out += modifiers[i].name;
    }
    return out;
}

void validate_modifiers_not_empty(const std::vector<ModifierDesc>& modifiers) {
    if (modifiers.empty()) {
        throw std::invalid_argument("modifier_fn list cannot be empty");
    }
}

namespace {

std::string input_fields_count_message(const char* what, std::size_t count,
                                       std::size_t num_modifiers) {
    return std::string("Number of input ") + what + " (" + std::to_string(count) +
           ") must be 1 or equal to number of modifiers (" + std::to_string(num_modifiers) + ")";
}

}  // namespace

std::vector<std::vector<std::string>> normalize_input_fields(
    int input_kind, const std::vector<std::vector<std::string>>& input_fields,
    const std::vector<ModifierDesc>& modifiers) {
    if (input_kind == 0) {
        return std::vector<std::vector<std::string>>(modifiers.size(), input_fields.at(0));
    }
    if (input_kind == 1) {
        if (input_fields.size() == 1) {
            return std::vector<std::vector<std::string>>(modifiers.size(), input_fields[0]);
        }
        if (input_fields.size() == modifiers.size()) {
            std::vector<std::vector<std::string>> out;
            out.reserve(input_fields.size());
            for (const auto& field : input_fields) {
                out.push_back({field.at(0)});
            }
            return out;
        }
        throw std::invalid_argument(input_fields_count_message(
            "fields", input_fields.size(), modifiers.size()) +
            ". For multi-input per modifier, pass a list of lists.");
    }
    if (input_kind == 2) {
        if (input_fields.size() == 1) {
            return std::vector<std::vector<std::string>>(modifiers.size(), input_fields[0]);
        }
        if (input_fields.size() == modifiers.size()) {
            return input_fields;
        }
        throw std::invalid_argument(
            input_fields_count_message("field groups", input_fields.size(), modifiers.size()));
    }
    throw std::invalid_argument("input_fields must be str, list[str], or list[list[str]]");
}

std::vector<std::string> normalize_output_fields(
    int output_kind, const std::vector<std::string>& output_fields,
    const std::vector<bool>& present, const std::vector<std::vector<std::string>>& input_fields,
    const std::vector<ModifierDesc>& modifiers) {
    auto inplace_or_error = [&](const std::vector<std::string>& inputs) -> std::string {
        if (inputs.size() == 1) {
            return inputs[0];
        }
        throw std::invalid_argument(
            "Implicit in-place (None) not allowed for a modifier with multiple input fields. "
            "Provide an explicit output column.");
    };

    if (output_kind == 0) {
        bool all_single = true;
        for (const auto& inputs : input_fields) {
            if (inputs.size() != 1) {
                all_single = false;
                break;
            }
        }
        if (all_single) {
            std::vector<std::string> out;
            out.reserve(input_fields.size());
            for (const auto& inputs : input_fields) {
                out.push_back(inputs[0]);
            }
            return out;
        }
        throw std::invalid_argument(
            "output_fields must be provided when any modifier has multiple input fields. "
            "Provide a single name to reuse or a list[str] with one name per modifier.");
    }
    if (output_kind == 1) {
        return std::vector<std::string>(modifiers.size(), output_fields.at(0));
    }
    if (output_kind == 2) {
        if (output_fields.size() == 1) {
            if (!present[0]) {
                std::vector<std::string> out;
                out.reserve(input_fields.size());
                for (const auto& inputs : input_fields) {
                    out.push_back(inplace_or_error(inputs));
                }
                return out;
            }
            return std::vector<std::string>(modifiers.size(), output_fields[0]);
        }
        if (output_fields.size() == modifiers.size()) {
            std::vector<std::string> out;
            out.reserve(output_fields.size());
            for (std::size_t i = 0; i < output_fields.size(); ++i) {
                out.push_back(present[i] ? output_fields[i] : inplace_or_error(input_fields[i]));
            }
            return out;
        }
        throw std::invalid_argument("Number of output fields (" +
                                    std::to_string(output_fields.size()) +
                                    ") must be 1 or equal to number of modifiers (" +
                                    std::to_string(modifiers.size()) + ")");
    }
    throw std::invalid_argument("output_field must be str, list[str | None], or None");
}

}  // namespace curator
