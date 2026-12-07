#include "curator/stages/interleaved/filter/image_to_text_ratio.h"

#include <algorithm>
#include <map>
#include <stdexcept>

#include "curator/python_semantics.h"
#include "curator/stages/detail/fragments.h"

namespace curator {
namespace {

// len(str(value).split()): Python str.split() on runs of str.isspace() whitespace.
long long py_word_count(const std::string& text) {
    long long count = 0;
    std::size_t i = 0;
    while (i < text.size()) {
        unsigned cp = next_utf8_code_point(text, i);
        if (is_python_whitespace(cp)) {
            continue;
        }
        ++count;
        while (i < text.size()) {
            const std::size_t word_char = i;
            cp = next_utf8_code_point(text, i);
            if (is_python_whitespace(cp)) {
                i = word_char;
                break;
            }
        }
    }
    return count;
}

std::string fragment_or_null(const DocumentBatch::Record& record, const char* key) {
    const auto it = record.find(key);
    return it == record.end() ? "null" : it->second;
}

// pandas groupby treats numerically equal keys (5 and 5.0) as one group.
std::string group_key(const std::string& fragment) {
    if (detail::fragment_is_number(fragment)) {
        double value = detail::fragment_to_double(fragment);
        if (value == 0.0) {
            value = 0.0;  // -0.0 == 0.0 for key equality
        }
        std::string token = "n#";
        token.append(reinterpret_cast<const char*>(&value), sizeof value);
        return token;
    }
    return fragment;
}

bool is_modality(const DocumentBatch::Record& record, const char* value) {
    const std::string modality = fragment_or_null(record, "modality");
    return detail::fragment_is_string(modality) && decode_json_string(modality) == value;
}

}  // namespace

std::vector<bool> InterleavedImageToTextRatioFilterStage::content_keep_mask(
    const std::vector<DocumentBatch::Record>& rows, const std::vector<std::string>& columns) const {
    std::vector<bool> keep(rows.size(), true);
    const bool has_sample_id =
        std::find(columns.begin(), columns.end(), "sample_id") != columns.end();
    const bool has_text_content =
        std::find(columns.begin(), columns.end(), "text_content") != columns.end();
    if (!has_sample_id) {
        return keep;
    }
    // groupby("sample_id") drops null keys; those rows stay True via fillna(True).
    // The per-group group["modality"] access raises KeyError when the column is absent.
    if (std::find(columns.begin(), columns.end(), "modality") == columns.end()) {
        throw std::runtime_error("'modality'");
    }
    std::map<std::string, std::vector<std::size_t>> groups;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        const std::string sample_id = fragment_or_null(rows[i], "sample_id");
        if (detail::fragment_is_null(sample_id)) {
            continue;
        }
        groups[group_key(sample_id)].push_back(i);
    }
    for (const auto& group : groups) {
        long long image_count = 0;
        long long text_word_count = 0;
        for (const std::size_t i : group.second) {
            if (is_modality(rows[i], "image")) {
                ++image_count;
            } else if (is_modality(rows[i], "text") && has_text_content) {
                const std::string text = fragment_or_null(rows[i], "text_content");
                if (!detail::fragment_is_null(text)) {
                    text_word_count += py_word_count(detail::fragment_to_py_str(text));
                }
            }
        }
        const double denominator = text_word_count > 0 ? static_cast<double>(text_word_count) : 1.0;
        const double ratio = static_cast<double>(image_count) / denominator;
        const bool keep_sample = ratio >= min_ratio && (!has_max_ratio || ratio <= max_ratio);
        for (const std::size_t i : group.second) {
            keep[i] = keep_sample;
        }
    }
    return keep;
}

}  // namespace curator
