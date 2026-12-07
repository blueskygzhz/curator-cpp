#ifndef CURATOR_STAGES_TEXT_CONSTANTS_H
#define CURATOR_STAGES_TEXT_CONSTANTS_H

#include <string>
#include <vector>

namespace curator {

// Port of the data and compiled-regex behaviors of upstream
// nemo_curator/stages/text/utils/constants.py. The POSIX classes are Unicode-aware in the
// upstream `regex` module ([[:alpha:]] matches é; [[:digit:]] is ASCII-only); the C++ tables
// were enumerated from that exact matcher. regex_url reuses the port in filters/detail.h.

struct ConstantsData {
    // Mirrors the module-level tuples/sets/lists (policy_substrings are lowercased upstream).
    static const std::vector<std::string>& end_marks();          // (".", "?", "!", '"', "'")
    static const std::vector<std::string>& ellipsis_marks();
    static const std::vector<std::string>& policy_substrings();
    static const std::vector<std::string>& white_space_list();   // \t \n \r \b space
    static const std::vector<std::string>& common_english_words();
    static const std::vector<std::string>& bullet_list();
};

// Single-code-point matchers equivalent to regex.compile(...).findall(text) counts for the
// upstream single-character classes (every match is one code point).
//   regex_alpha    = regex.compile("[[:alpha:]]")     (Unicode alphabetic)
//   regex_digit    = regex.compile("[[:digit:]]")     (ASCII 0-9 only)
//   regex_alphanum = re.compile("[a-zA-Z0-9\n?!,.]")
//   regex_paren    = re.compile(r"{|}|⟨|⟩|\[|\]|\(|\)")
long long regex_alpha_count(const std::string& text);
long long regex_digit_count(const std::string& text);
long long regex_alphanum_count(const std::string& text);
long long regex_paren_count(const std::string& text);
bool regex_alpha_search(const std::string& text);
bool regex_digit_search(const std::string& text);

// regex_hash = re.compile("#+"): the number of maximal runs of '#'.
long long regex_hash_run_count(const std::string& text);

// regex_url = re.compile(r"https?://(?:[A-Za-z0-9$\-_@.&+/:=?#~]|[!*\(\),]|(?:%[0-9A-Fa-f]{2}))+"):
// non-overlapping match list, reusing the filters/detail.h port.
std::vector<std::string> regex_url_findall(const std::string& text);

}  // namespace curator

#endif
