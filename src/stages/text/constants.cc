// Port of the data and compiled-regex behaviors of upstream
// nemo_curator/stages/text/utils/constants.py.

#include "curator/stages/text/constants.h"

#include <utility>

#include "curator/python_semantics.h"
#include "detail/english_heuristic_data.h"
#include "detail/posix_classes_data.h"
#include "stages/text/filters/detail.h"

namespace curator {

namespace {

bool in_ranges(unsigned code, const std::pair<unsigned, unsigned>* ranges, std::size_t count) {
    // Ranges are sorted and disjoint: binary search.
    std::size_t lo = 0;
    std::size_t hi = count;
    while (lo < hi) {
        const std::size_t mid = lo + (hi - lo) / 2;
        if (code < ranges[mid].first) {
            hi = mid;
        } else if (code > ranges[mid].second) {
            lo = mid + 1;
        } else {
            return true;
        }
    }
    return false;
}

bool match_alpha(unsigned code) {
    return in_ranges(code, detail::kPosixAlphaRanges,
                     sizeof(detail::kPosixAlphaRanges) / sizeof(detail::kPosixAlphaRanges[0]));
}

bool match_digit(unsigned code) {
    return in_ranges(code, detail::kPosixDigitRanges,
                     sizeof(detail::kPosixDigitRanges) / sizeof(detail::kPosixDigitRanges[0]));
}

bool match_alphanum(unsigned code) {
    return (code >= 'a' && code <= 'z') || (code >= 'A' && code <= 'Z') ||
           (code >= '0' && code <= '9') || code == '\n' || code == '?' || code == '!' ||
           code == ',' || code == '.';
}

bool match_paren(unsigned code) {
    return code == '{' || code == '}' || code == 0x27E8 || code == 0x27E9 || code == '[' ||
           code == ']' || code == '(' || code == ')';
}

}  // namespace

const std::vector<std::string>& ConstantsData::end_marks() {
    static const std::vector<std::string> value = {".", "?", "!", "\"", "'"};
    return value;
}

const std::vector<std::string>& ConstantsData::ellipsis_marks() {
    static const std::vector<std::string> value = {"...", "[...]", "…", "(...)", "[…]",
                                                   "-»", "read more..", "read more"};
    return value;
}

const std::vector<std::string>& ConstantsData::policy_substrings() {
    static const std::vector<std::string> value(
        detail::policy_substrings,
        detail::policy_substrings + sizeof(detail::policy_substrings) / sizeof(char*));
    return value;
}

const std::vector<std::string>& ConstantsData::white_space_list() {
    static const std::vector<std::string> value = {"\t", "\n", "\r", "\b", " "};
    return value;
}

const std::vector<std::string>& ConstantsData::common_english_words() {
    static const std::vector<std::string> value = {"the", "be", "to", "of",
                                                   "and", "that", "have", "with"};
    return value;
}

const std::vector<std::string>& ConstantsData::bullet_list() {
    static const std::vector<std::string> value = {"•", "‣", "⁃", "⁌", "⁍", "∙",
                                                   "○", "●", "◘", "◦", "⦾", "⦿"};
    return value;
}

long long regex_alpha_count(const std::string& text) {
    long long count = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (match_alpha(next_utf8_code_point(text, i))) {
            ++count;
        }
    }
    return count;
}

long long regex_digit_count(const std::string& text) {
    long long count = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (match_digit(next_utf8_code_point(text, i))) {
            ++count;
        }
    }
    return count;
}

long long regex_alphanum_count(const std::string& text) {
    long long count = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (match_alphanum(next_utf8_code_point(text, i))) {
            ++count;
        }
    }
    return count;
}

long long regex_paren_count(const std::string& text) {
    long long count = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (match_paren(next_utf8_code_point(text, i))) {
            ++count;
        }
    }
    return count;
}

bool regex_alpha_search(const std::string& text) {
    for (std::size_t i = 0; i < text.size();) {
        if (match_alpha(next_utf8_code_point(text, i))) {
            return true;
        }
    }
    return false;
}

bool regex_digit_search(const std::string& text) {
    for (std::size_t i = 0; i < text.size();) {
        if (match_digit(next_utf8_code_point(text, i))) {
            return true;
        }
    }
    return false;
}

long long regex_hash_run_count(const std::string& text) {
    long long runs = 0;
    bool in_run = false;
    for (const char c : text) {
        if (c == '#') {
            if (!in_run) {
                ++runs;
                in_run = true;
            }
        } else {
            in_run = false;
        }
    }
    return runs;
}

std::vector<std::string> regex_url_findall(const std::string& text) {
    return filter_detail::find_urls(text);
}

}  // namespace curator
