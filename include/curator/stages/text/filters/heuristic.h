#ifndef CURATOR_STAGES_TEXT_FILTERS_HEURISTIC_H
#define CURATOR_STAGES_TEXT_FILTERS_HEURISTIC_H

#include <cstdint>
#include <string>

#include "curator/stages/text/filters/doc_filter.h"

namespace curator {

// Shared keep_document for ratio-style heuristic filters (filters/heuristic/*).
class RatioFilter : public DocumentFilter {
public:
    bool keep_document(const Score& score) const override;

protected:
    explicit RatioFilter(double cutoff, bool minimum = false) : cutoff_(cutoff), minimum_(minimum) {}

private:
    double cutoff_;
    bool minimum_;
};

// ---- filters/heuristic/string.py -----------------------------------------------------------

class WordCountFilter : public DocumentFilter {
public:
    explicit WordCountFilter(std::int64_t min_words = 50, std::int64_t max_words = 100000,
                             const std::string& lang = "en");
    const char* name() const override { return "word_count"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::int64_t min_words_;
    std::int64_t max_words_;
};

class LongWordFilter : public DocumentFilter {
public:
    explicit LongWordFilter(std::int64_t max_word_length = 1000, const std::string& lang = "en");
    const char* name() const override { return "max_word_length"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::int64_t max_word_length_;
};

class MeanWordLengthFilter : public DocumentFilter {
public:
    explicit MeanWordLengthFilter(double min_mean_word_length = 3, double max_mean_word_length = 10,
                                  const std::string& lang = "en");
    const char* name() const override { return "mean_word_length"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    double min_mean_word_length_;
    double max_mean_word_length_;
};

class NonAlphaNumericFilter : public RatioFilter {
public:
    explicit NonAlphaNumericFilter(double cutoff = 0.25) : RatioFilter(cutoff) {}
    const char* name() const override { return "alpha_numeric"; }
    Score score_document(const std::string& text) const override;
};

class NumbersFilter : public RatioFilter {
public:
    explicit NumbersFilter(double cutoff = 0.15) : RatioFilter(cutoff) {}
    const char* name() const override { return "numbers_ratio"; }
    Score score_document(const std::string& text) const override;
};

class WhiteSpaceFilter : public RatioFilter {
public:
    explicit WhiteSpaceFilter(double cutoff = 0.25) : RatioFilter(cutoff) {}
    const char* name() const override { return "white_space"; }
    Score score_document(const std::string& text) const override;
};

class ParenthesesFilter : public RatioFilter {
public:
    explicit ParenthesesFilter(double cutoff = 0.1) : RatioFilter(cutoff) {}
    const char* name() const override { return "parentheses_ratio"; }
    Score score_document(const std::string& text) const override;
};

class UrlsFilter : public RatioFilter {
public:
    explicit UrlsFilter(double cutoff = 0.2) : RatioFilter(cutoff) {}
    const char* name() const override { return "urls_ratio"; }
    Score score_document(const std::string& text) const override;
};

class PunctuationFilter : public RatioFilter {
public:
    explicit PunctuationFilter(double cutoff = 0.85) : RatioFilter(cutoff) {}
    const char* name() const override { return "punctuation"; }
    Score score_document(const std::string& text) const override;
};

// ---- filters/heuristic/repetition.py -------------------------------------------------------

class RepeatedLinesFilter : public RatioFilter {
public:
    explicit RepeatedLinesFilter(double cutoff = 0.7) : RatioFilter(cutoff, true) {}
    const char* name() const override { return "repeated_lines"; }
    Score score_document(const std::string& text) const override;
};

class RepeatedParagraphsFilter : public RatioFilter {
public:
    explicit RepeatedParagraphsFilter(double cutoff = 0.7) : RatioFilter(cutoff, true) {}
    const char* name() const override { return "repeated_paragraphs"; }
    Score score_document(const std::string& text) const override;
};

class RepeatedLinesByCharFilter : public RatioFilter {
public:
    explicit RepeatedLinesByCharFilter(double cutoff = 0.8) : RatioFilter(cutoff, true) {}
    const char* name() const override { return "repeated_lines_char"; }
    Score score_document(const std::string& text) const override;
};

class RepeatedParagraphsByCharFilter : public RatioFilter {
public:
    explicit RepeatedParagraphsByCharFilter(double cutoff = 0.8) : RatioFilter(cutoff, true) {}
    const char* name() const override { return "repeated_paragraphs_char"; }
    Score score_document(const std::string& text) const override;
};

// ---- filters/heuristic/string.py (continued) ------------------------------------------------

class SymbolsToWordsFilter : public RatioFilter {
public:
    explicit SymbolsToWordsFilter(double cutoff = 0.1, const std::string& lang = "en");
    const char* name() const override { return "symbol_to_word"; }
    Score score_document(const std::string& text) const override;
};

class BoilerPlateStringFilter : public RatioFilter {
public:
    explicit BoilerPlateStringFilter(bool remove_if_at_top_or_bottom = true, double cutoff = 0.4);
    const char* name() const override { return "boilerplate_string_ratio"; }
    Score score_document(const std::string& text) const override;
};

class WordsWithoutAlphabetsFilter : public RatioFilter {
public:
    explicit WordsWithoutAlphabetsFilter(double cutoff = 0.8, const std::string& lang = "en");
    const char* name() const override { return "words_without_alphabets"; }
    Score score_document(const std::string& text) const override;
};

class CommonEnglishWordsFilter : public DocumentFilter {
public:
    explicit CommonEnglishWordsFilter(std::int64_t cutoff = 2, bool stop_at_false = true);
    const char* name() const override { return "common_english_words"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::int64_t cutoff_;
    bool stop_at_false_;
};

class EllipsisFilter : public RatioFilter {
public:
    explicit EllipsisFilter(double cutoff = 0.3) : RatioFilter(cutoff) {}
    const char* name() const override { return "ellipsis"; }
    Score score_document(const std::string& text) const override;
};

class BulletsFilter : public RatioFilter {
public:
    explicit BulletsFilter(double cutoff = 0.9) : RatioFilter(cutoff) {}
    const char* name() const override { return "bullet_ratio"; }
    Score score_document(const std::string& text) const override;
};

class RepeatingTopNGramsFilter : public RatioFilter {
public:
    explicit RepeatingTopNGramsFilter(std::size_t n = 2, double cutoff = 0.2, const std::string& lang = "en");
    const char* name() const override { return name_.c_str(); }
    Score score_document(const std::string& text) const override;

private:
    std::size_t n_;
    std::string name_;
};

class RepeatingDuplicateNGramsFilter : public RatioFilter {
public:
    explicit RepeatingDuplicateNGramsFilter(std::size_t n = 2, double cutoff = 0.2, const std::string& lang = "en");
    const char* name() const override { return name_.c_str(); }
    Score score_document(const std::string& text) const override;

private:
    std::size_t n_;
    std::string name_;
};

class PornographicUrlsFilter : public DocumentFilter {
public:
    PornographicUrlsFilter();
    // Upstream leaves _name at the class name.
    const char* name() const override { return "PornographicUrlsFilter"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;
};

class SubstringFilter : public DocumentFilter {
public:
    SubstringFilter(const std::string& substring, const std::string& position);
    // Upstream leaves _name at the class name.
    const char* name() const override { return "SubstringFilter"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::string substring_;
    std::string position_;
};

}  // namespace curator

#endif
