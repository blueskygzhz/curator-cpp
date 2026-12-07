#ifndef CURATOR_STAGES_TEXT_TEXT_UTILS_H
#define CURATOR_STAGES_TEXT_TEXT_UTILS_H

#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace curator {

// Ports of the pure text helpers of upstream nemo_curator/stages/text/utils/text_utils.py.
// The comment/docstring extractors (get_comments, get_docstrings,
// get_comments_and_docstring) are not ported: they depend on CPython's tokenize/ast modules.

// document.split("\n\n")
std::vector<std::string> get_paragraphs(const std::string& document);

// [x for x in document.split("\n") if len(x.strip()) > 0]
// (strip() uses Python str whitespace, aligned with the Unicode 13 whitespace set)
std::vector<std::string> get_sentences(const std::string& document);

// list(zip(*[input_list[i:] for i in range(n)])): n-grams as consecutive n-tuples;
// empty when n <= 0 or n > len(input_list).
std::vector<std::vector<std::string>> get_ngrams(const std::vector<std::string>& input_list,
                                                 std::size_t n);

// True when the sorted indices form a contiguous run at the top, the bottom, or both,
// and do not cover every paragraph.
bool is_paragraph_indices_in_top_or_bottom_only(
    const std::vector<long long>& boilerplate_paragraph_indices, long long num_paragraphs);

// str.translate removing string.punctuation (the 32 ASCII punctuation characters) after
// Python str.lower() (Final_Sigma rule included).
std::string remove_punctuation(const std::string& str_in);

// The quirky upstream get_words(): lowercase, remove punctuation, then scan for words that
// start at a non-space preceded by a space (or at index 0). Word positions are indices into
// the transformed text, counted in code points, like Python string indexing.
std::pair<std::vector<std::string>, std::vector<long long>> get_words(const std::string& text);

}  // namespace curator

#endif
