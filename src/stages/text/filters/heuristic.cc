// Ports of upstream filters/heuristic/string.py and filters/heuristic/repetition.py.

#include "curator/stages/text/filters/heuristic.h"

#include "detail.h"

#include <limits>
#include <unordered_map>
#include <unordered_set>

namespace curator {
namespace fd = filter_detail;

bool RatioFilter::keep_document(const Score& score) const {
    return minimum_ ? score.value() >= cutoff_ : score.value() <= cutoff_;
}

WordCountFilter::WordCountFilter(std::int64_t min_words, std::int64_t max_words, const std::string& lang)
    : min_words_(min_words), max_words_(max_words) {
    fd::require_whitespace_splitter(lang);
}

Score WordCountFilter::score_document(const std::string& text) const {
    return Score(fd::word_lengths(text).count);
}

bool WordCountFilter::keep_document(const Score& score) const {
    return min_words_ <= score.value() && score.value() <= max_words_;
}

LongWordFilter::LongWordFilter(std::int64_t max_word_length, const std::string& lang)
    : max_word_length_(max_word_length) {
    fd::require_whitespace_splitter(lang);
    if (max_word_length_ == std::numeric_limits<std::int64_t>::max()) {
        throw std::out_of_range("max_word_length must leave room for the empty-text score");
    }
}

Score LongWordFilter::score_document(const std::string& text) const {
    const auto lengths = fd::word_lengths(text);
    return Score(lengths.count == 0 ? max_word_length_ + 1 : lengths.longest);
}

bool LongWordFilter::keep_document(const Score& score) const { return score.value() <= max_word_length_; }

MeanWordLengthFilter::MeanWordLengthFilter(double min_mean_word_length, double max_mean_word_length,
                                           const std::string& lang)
    : min_mean_word_length_(min_mean_word_length), max_mean_word_length_(max_mean_word_length) {
    fd::require_whitespace_splitter(lang);
}

Score MeanWordLengthFilter::score_document(const std::string& text) const {
    const auto lengths = fd::word_lengths(text);
    return Score(lengths.count ? static_cast<double>(lengths.total) / lengths.count : 0.0);
}

bool MeanWordLengthFilter::keep_document(const Score& score) const {
    return min_mean_word_length_ <= score.value() && score.value() <= max_mean_word_length_;
}

Score NonAlphaNumericFilter::score_document(const std::string& text) const {
    return fd::character_ratio(text, [](unsigned c) {
        return !(fd::ascii_alpha(c) || fd::ascii_digit(c) || fd::one_of(c, "\n?!,."));
    });
}

Score NumbersFilter::score_document(const std::string& text) const {
    return fd::character_ratio(text, fd::ascii_digit);
}

Score WhiteSpaceFilter::score_document(const std::string& text) const {
    return fd::character_ratio(text, [](unsigned c) { return fd::one_of(c, "\t\n\r\b "); });
}

Score ParenthesesFilter::score_document(const std::string& text) const {
    return fd::character_ratio(text, [](unsigned c) {
        return fd::one_of(c, "{}[]()") || c == 0x27e8 || c == 0x27e9;
    });
}

Score UrlsFilter::score_document(const std::string& text) const {
    std::size_t length = 0, matched = 0;
    for (std::size_t i = 0; i < text.size();) {
        const std::size_t prefix = text.compare(i, 8, "https://") == 0 ? 8
                                 : text.compare(i, 7, "http://") == 0 ? 7 : 0;
        if (prefix && fd::url_token_size(text, i + prefix)) {
            const auto start = i;
            i += prefix;
            while (const auto size = fd::url_token_size(text, i)) {
                i += size;
            }
            const auto size = i - start;
            length += size;
            matched += size;
        } else {
            fd::next_code_point(text, i);
            ++length;
        }
    }
    return fd::fraction(matched, length, 1.0);
}

Score PunctuationFilter::score_document(const std::string& text) const {
    const auto lines = fd::segments(text, false);
    std::size_t count = 0;
    for (const auto& line : lines) {
        count += !fd::one_of(line.last_non_space, ".?!\"'");
    }
    return fd::fraction(count, lines.size(), 1.0);
}

Score RepeatedLinesFilter::score_document(const std::string& text) const { return fd::uniqueness(text, false, false); }
Score RepeatedParagraphsFilter::score_document(const std::string& text) const { return fd::uniqueness(text, true, false); }
Score RepeatedLinesByCharFilter::score_document(const std::string& text) const { return fd::uniqueness(text, false, true); }
Score RepeatedParagraphsByCharFilter::score_document(const std::string& text) const { return fd::uniqueness(text, true, true); }

SymbolsToWordsFilter::SymbolsToWordsFilter(double cutoff, const std::string& lang) : RatioFilter(cutoff) {
    fd::require_whitespace_splitter(lang);
}

Score SymbolsToWordsFilter::score_document(const std::string& text) const {
    std::size_t length, count = 0;
    const auto words = fd::tokenize(text, length);
    for (const auto& word : words) {
        const bool ellipsis = std::any_of(std::begin(fd::ellipsis_marks), std::end(fd::ellipsis_marks),
                                          [&](const char* mark) { return word.text == mark; });
        std::size_t runs = 0;
        bool in_run = false;
        for (char c : word.text) {
            runs += c == '#' && !in_run;
            in_run = c == '#';
        }
        count += ellipsis || runs > word.length / 2;
    }
    return fd::fraction(count, words.size(), 1.0);
}

BoilerPlateStringFilter::BoilerPlateStringFilter(bool, double cutoff) : RatioFilter(cutoff) {}

Score BoilerPlateStringFilter::score_document(const std::string& text) const {
    const auto parts = fd::segments(text, true, true);
    std::size_t matches = 0;
    for (const auto& part : parts) {
        const auto lower = fd::lowercase_for_english_matching(part.data);
        if (lower.find("lorem ipsum") != std::string::npos) {
            return Score(1.0);
        }
        matches += std::any_of(std::begin(detail::policy_substrings), std::end(detail::policy_substrings),
                               [&](const char* phrase) { return lower.find(phrase) != std::string::npos; });
    }
    return fd::fraction(matches, parts.size(), 0.0);
}

WordsWithoutAlphabetsFilter::WordsWithoutAlphabetsFilter(double cutoff, const std::string& lang)
    : RatioFilter(cutoff, true) {
    fd::require_whitespace_splitter(lang);
}

Score WordsWithoutAlphabetsFilter::score_document(const std::string& text) const {
    std::size_t length;
    const auto words = fd::tokenize(text, length, true);
    const auto count = std::count_if(words.begin(), words.end(),
                                     [](const fd::Token& word) { return word.alphabetic; });
    return fd::fraction(count, words.size(), 0.0);
}

CommonEnglishWordsFilter::CommonEnglishWordsFilter(std::int64_t cutoff, bool stop_at_false)
    : cutoff_(cutoff), stop_at_false_(stop_at_false) {}

Score CommonEnglishWordsFilter::score_document(const std::string& text) const {
    static const std::unordered_set<std::string> common{"the", "be", "to", "of", "and", "that", "have", "with"};
    std::size_t length;
    std::int64_t count = 0;
    for (const auto& word : fd::tokenize(text, length)) {
        count += common.count(word.text);
        if (stop_at_false_ && count >= cutoff_) {
            break;
        }
    }
    return Score(count);
}

bool CommonEnglishWordsFilter::keep_document(const Score& score) const { return score.value() >= cutoff_; }

Score EllipsisFilter::score_document(const std::string& text) const {
    const auto lines = fd::segments(text, false);
    std::size_t count = 0;
    for (const auto& line : lines) {
        const auto lower = fd::lowercase_for_english_matching(line.data.substr(0, line.end));
        count += std::any_of(std::begin(fd::ellipsis_marks), std::end(fd::ellipsis_marks), [&](const std::string& mark) {
            return lower.size() >= mark.size() && lower.compare(lower.size() - mark.size(), mark.size(), mark) == 0;
        });
    }
    return fd::fraction(count, lines.size(), 1.0);
}

Score BulletsFilter::score_document(const std::string& text) const {
    static const unsigned bullets[] = {0x2022, 0x2023, 0x2043, 0x204c, 0x204d, 0x2219,
                                       0x25cb, 0x25cf, 0x25d8, 0x25e6, 0x29be, 0x29bf};
    const auto lines = fd::segments(text, false);
    const auto count = std::count_if(lines.begin(), lines.end(), [&](const fd::Segment& line) {
        return std::find(std::begin(bullets), std::end(bullets), line.first_non_space) != std::end(bullets);
    });
    return fd::fraction(count, lines.size(), 1.0);
}

RepeatingTopNGramsFilter::RepeatingTopNGramsFilter(std::size_t n, double cutoff, const std::string& lang)
    : RatioFilter(cutoff), n_(n), name_("repeating_top_" + std::to_string(n) + "grams") {
    fd::require_whitespace_splitter(lang);
    if (!n_) {
        throw std::invalid_argument("n-gram size must be positive");
    }
}

Score RepeatingTopNGramsFilter::score_document(const std::string& text) const {
    std::size_t length;
    const auto words = fd::tokenize(text, length);
    if (words.size() < n_) {
        return Score(1.0);
    }
    std::unordered_map<std::string, std::pair<std::size_t, std::size_t>> counts;
    std::size_t best_count = 0, best_start = words.size();
    std::string best;
    for (std::size_t i = 0; i <= words.size() - n_; ++i) {
        const auto key = fd::join_ngram(words, i, n_);
        auto& entry = counts.emplace(key, std::make_pair(0, i)).first->second;
        ++entry.first;
        if (entry.first > best_count || (entry.first == best_count && entry.second < best_start)) {
            best_count = entry.first;
            best_start = entry.second;
            best = key;
        }
    }
    std::size_t characters = n_ - 1;
    for (std::size_t j = 0; j < n_; ++j) {
        characters += words[best_start + j].length;
    }
    std::size_t removed = 0;
    for (auto pos = text.find(best); pos != std::string::npos; pos = text.find(best, pos + best.size())) {
        removed += characters;
    }
    return fd::fraction(removed, length, 1.0);
}

RepeatingDuplicateNGramsFilter::RepeatingDuplicateNGramsFilter(std::size_t n, double cutoff, const std::string& lang)
    : RatioFilter(cutoff), n_(n), name_("repeating_dup_" + std::to_string(n) + "gram") {
    fd::require_whitespace_splitter(lang);
    if (!n_) {
        throw std::invalid_argument("n-gram size must be positive");
    }
}

Score RepeatingDuplicateNGramsFilter::score_document(const std::string& text) const {
    std::size_t length;
    const auto words = fd::tokenize(text, length);
    if (words.size() < n_) {
        return Score(1.0);
    }
    std::unordered_set<std::string> seen;
    std::size_t overlap = 0, duplicate_chars = 0;
    for (std::size_t i = 0; i <= words.size() - n_; ++i) {
        if (!seen.insert(fd::join_ngram(words, i, n_)).second) {
            duplicate_chars += std::min(n_ - overlap, n_ - 1);
            for (auto j = overlap; j < n_; ++j) {
                duplicate_chars += words[i + j].length;
            }
            overlap = n_;
        }
        if (overlap) {
            --overlap;
        }
    }
    return fd::fraction(duplicate_chars, length, 1.0);
}

PornographicUrlsFilter::PornographicUrlsFilter() = default;

Score PornographicUrlsFilter::score_document(const std::string& text) const {
    for (const auto& url : fd::find_urls(text)) {
        if (url.find("porn") != std::string::npos) {
            return Score(static_cast<std::int64_t>(1));
        }
    }
    return Score(static_cast<std::int64_t>(0));
}

bool PornographicUrlsFilter::keep_document(const Score& score) const { return score.value() != 1; }

SubstringFilter::SubstringFilter(const std::string& substring, const std::string& position)
    : substring_(substring), position_(position) {
    if (position_ != "prefix" && position_ != "suffix" && position_ != "any") {
        throw std::invalid_argument("Invalid position: " + position_ + ". Must be one of: prefix, suffix, any.");
    }
}

Score SubstringFilter::score_document(const std::string& text) const {
    bool found;
    if (position_ == "prefix") {
        found = text.compare(0, substring_.size(), substring_) == 0;
    } else if (position_ == "suffix") {
        found = text.size() >= substring_.size() &&
                text.compare(text.size() - substring_.size(), substring_.size(), substring_) == 0;
    } else {
        found = text.find(substring_) != std::string::npos;
    }
    return Score(static_cast<std::int64_t>(found ? 1 : 0));
}

bool SubstringFilter::keep_document(const Score& score) const { return score.value() == 1; }

}  // namespace curator
