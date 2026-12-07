// Ports of the pure filters in upstream filters/heuristic/code/code.py.

#include "curator/stages/text/filters/code.h"

#include "detail.h"

#include <algorithm>

namespace curator {
namespace fd = filter_detail;

NumberOfLinesOfCodeFilter::NumberOfLinesOfCodeFilter(std::int64_t min_lines, std::int64_t max_lines)
    : min_lines_(min_lines), max_lines_(max_lines) {}

Score NumberOfLinesOfCodeFilter::score_document(const std::string& text) const {
    return Score(static_cast<std::int64_t>(std::count(text.begin(), text.end(), '\n')) + 1);
}

bool NumberOfLinesOfCodeFilter::keep_document(const Score& score) const {
    return min_lines_ <= score.value() && score.value() <= max_lines_;
}

XMLHeaderFilter::XMLHeaderFilter(std::int64_t char_prefix_search_length)
    : char_prefix_search_length_(char_prefix_search_length) {}

Score XMLHeaderFilter::score_document(const std::string& text) const {
    const auto prefix = fd::python_prefix(text, char_prefix_search_length_);
    return Score(static_cast<std::int64_t>(prefix.find("<?xml version=") != std::string::npos ? 1 : 0));
}

bool XMLHeaderFilter::keep_document(const Score& score) const { return score.value() != 1; }

AlphaFilter::AlphaFilter(double min_alpha_ratio) : min_alpha_ratio_(min_alpha_ratio) {}

Score AlphaFilter::score_document(const std::string& text) const {
    std::size_t length = 0, count = 0;
    for (std::size_t i = 0; i < text.size(); ++length) {
        count += fd::is_alphabetic(fd::next_code_point(text, i));
    }
    if (length == 0) {
        // Upstream divides by len(source) and raises ZeroDivisionError for empty documents.
        throw std::runtime_error("ZeroDivisionError: division by zero");
    }
    return Score(static_cast<double>(count) / static_cast<double>(length));
}

bool AlphaFilter::keep_document(const Score& score) const { return score.value() >= min_alpha_ratio_; }

}  // namespace curator
