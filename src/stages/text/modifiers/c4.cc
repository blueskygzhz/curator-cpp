// Port of upstream modifiers/string/c4.py BoilerPlateStringModifier.

#include "curator/stages/text/modifiers/c4.h"

#include "curator/python_semantics.h"
#include "detail/english_heuristic_data.h"

#include <algorithm>
#include <string>
#include <vector>

namespace curator {
namespace {

// Python str.strip() over the full str.isspace() set.
std::string python_strip(const std::string& text) {
    std::vector<unsigned> points;
    for (std::size_t i = 0; i < text.size();) {
        points.push_back(next_utf8_code_point(text, i));
    }
    std::size_t begin = 0;
    std::size_t end = points.size();
    while (begin < end && is_python_whitespace(points[begin])) {
        ++begin;
    }
    while (end > begin && is_python_whitespace(points[end - 1])) {
        --end;
    }
    std::string out;
    for (std::size_t i = begin; i < end; ++i) {
        append_utf8_code_point(out, points[i]);
    }
    return out;
}

}  // namespace

BoilerPlateStringModifier::BoilerPlateStringModifier(bool remove_if_at_top_or_bottom)
    : remove_if_at_top_or_bottom_(remove_if_at_top_or_bottom) {}

std::string BoilerPlateStringModifier::modify_document(const std::string& text) const {
    // get_paragraphs: document.split("\n\n")
    std::vector<std::string> paragraphs;
    std::size_t start = 0;
    while (true) {
        const std::size_t pos = text.find("\n\n", start);
        paragraphs.push_back(text.substr(start, pos == std::string::npos ? pos : pos - start));
        if (pos == std::string::npos) {
            break;
        }
        start = pos + 2;
    }

    std::vector<std::size_t> boilerplate_indices;
    for (std::size_t idx = 0; idx < paragraphs.size(); ++idx) {
        const std::string lowered = python_lower(python_strip(paragraphs[idx]));
        if (lowered.find("lorem ipsum") != std::string::npos) {
            return "";
        }
        const bool policy = std::any_of(std::begin(detail::policy_substrings), std::end(detail::policy_substrings),
                                        [&](const char* phrase) { return lowered.find(phrase) != std::string::npos; });
        if (policy) {
            if (!remove_if_at_top_or_bottom_) {
                return "";
            }
            boilerplate_indices.push_back(idx);
        }
    }

    if (boilerplate_indices.empty()) {
        return text;
    }

    // is_paragraph_indices_in_top_or_bottom_only
    const std::size_t num_paragraphs = paragraphs.size();
    bool top_or_bottom_only;
    if (boilerplate_indices.size() == num_paragraphs) {
        top_or_bottom_only = false;
    } else {
        std::size_t num_top = 0;
        while (num_top < boilerplate_indices.size() && boilerplate_indices[num_top] == num_top) {
            ++num_top;
        }
        const std::size_t bottom_count = boilerplate_indices.size() - num_top;
        top_or_bottom_only = true;
        for (std::size_t k = 0; k < bottom_count; ++k) {
            if (boilerplate_indices[num_top + k] != num_paragraphs - bottom_count + k) {
                top_or_bottom_only = false;
                break;
            }
        }
    }

    if (!top_or_bottom_only) {
        return text;
    }

    std::string modified;
    std::size_t removed = 0;
    for (std::size_t idx = 0; idx < num_paragraphs; ++idx) {
        if (removed < boilerplate_indices.size() && idx == boilerplate_indices[removed]) {
            ++removed;
            continue;
        }
        if (!modified.empty()) {
            modified += "\n\n";
        }
        modified += paragraphs[idx];
    }
    return modified;
}

}  // namespace curator
