#ifndef CURATOR_STAGES_TEXT_FILTERS_DETAIL_H
#define CURATOR_STAGES_TEXT_FILTERS_DETAIL_H

// Shared helpers of the text filter implementations (Python text semantics, segmentation,
// tokenization). Internal to the filters translation units; not public API.

#include "curator/python_semantics.h"
#include "curator/stages/text/filters/score_filter.h"
#include "detail/english_heuristic_data.h"
#include "detail/regex_alpha_data.h"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace curator {
namespace filter_detail {

void require_whitespace_splitter(std::string lang);
bool is_python_space(unsigned code);
unsigned next_code_point(const std::string& text, std::size_t& i);

struct WordLengths {
    std::int64_t count = 0;
    std::int64_t total = 0;
    std::int64_t longest = 0;
};

WordLengths word_lengths(const std::string& text);

bool ascii_digit(unsigned c);
bool ascii_alpha(unsigned c);
bool ascii_hex(unsigned c);
bool one_of(unsigned code, const char* chars);

Score fraction(std::size_t part, std::size_t total, double empty_value);

template <typename Predicate>
Score character_ratio(const std::string& text, Predicate matches) {
    std::size_t length = 0, count = 0;
    for (std::size_t i = 0; i < text.size(); ++length) {
        count += matches(next_code_point(text, i));
    }
    return fraction(count, length, 1.0);
}

std::size_t url_token_size(const std::string& text, std::size_t i);
// regex_url.findall(text): every "https?://" followed by one or more URL characters.
std::vector<std::string> find_urls(const std::string& text);

struct Segment {
    std::string data;
    std::size_t length;
    unsigned first_non_space;
    unsigned last_non_space;
    std::size_t end;
};

std::vector<Segment> segments(const std::string& text, bool paragraphs, bool keep_blank = false);
Score uniqueness(const std::string& text, bool paragraphs, bool by_char);

struct Token {
    std::string text;
    std::size_t length = 0;
    bool alphabetic = false;
};

// Mirrors regex.compile("[[:alpha:]]") from the upstream `regex` module.
bool is_alphabetic(unsigned c);
std::vector<Token> tokenize(const std::string& text, std::size_t& length, bool check_alpha = false);

extern const char* const ellipsis_marks[8];

// Byte prefix of text[:limit] using Python slice semantics over code points.
std::string python_prefix(const std::string& text, std::int64_t limit);

std::string lowercase_for_english_matching(const std::string& text);
std::string join_ngram(const std::vector<Token>& words, std::size_t start, std::size_t n);
std::string collapse_newlines(const std::string& text, const std::string& token);

}  // namespace filter_detail
}  // namespace curator

#endif
