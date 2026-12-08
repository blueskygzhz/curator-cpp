// Filter construction shared by the CLI and the stage registry (see
// include/curator/stages/text/filters/factory.h).

#include "curator/stages/text/filters/factory.h"

#include "curator/stages/text/filters/code.h"
#include "curator/stages/text/filters/heuristic.h"
#include "curator/stages/text/filters/histogram.h"
#include "curator/stages/text/filters/per_extension.h"

#include <cmath>
#include <cstdint>
#include <limits>
#include <locale>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::size_t length_arg(const std::string& option, const std::string& value) {
    if (value.empty()) {
        throw std::invalid_argument(option + " requires a nonnegative integer");
    }
    std::size_t result = 0;
    for (char c : value) {
        if (c < '0' || c > '9') {
            throw std::invalid_argument(option + " requires a nonnegative integer");
        }
        const std::size_t digit = c - '0';
        if (result > (std::numeric_limits<std::size_t>::max() - digit) / 10) {
            throw std::invalid_argument(option + " is too large");
        }
        result = result * 10 + digit;
    }
    return result;
}

template <typename T>
T number_arg(const std::string& name, const std::string& value, T fallback) {
    if (value.empty()) {
        return fallback;
    }
    std::istringstream input(value);
    input.imbue(std::locale::classic());
    T result;
    if (!(input >> std::noskipws >> result) || !input.eof() ||
        !std::isfinite(static_cast<long double>(result))) {
        throw std::invalid_argument("invalid " + name + " value: " + value);
    }
    return result;
}

}  // namespace

ScoreFilter::Filter make_document_filter(const DocumentFilterOptions& options, const std::string& lang) {
    const auto& name = options.name;
    const auto& minimum = options.minimum;
    const auto& maximum = options.maximum;
    const bool ngram_filter = name == "repeating-top-ngrams" || name == "repeating-duplicate-ngrams";
    const bool per_extension = name == "per-extension";
    if (!options.ngram_size.empty() && !ngram_filter) {
        throw std::invalid_argument("--ngram-size requires an n-gram filter");
    }
    if (!options.prefix_length.empty() && name != "xml-header") {
        throw std::invalid_argument("--prefix-length requires xml-header");
    }
    if (options.count_all && name != "common-english-words") {
        throw std::invalid_argument("--count-all requires common-english-words");
    }
    if (!per_extension && (options.extension_set || options.extension_none || !options.metadata_file.empty())) {
        throw std::invalid_argument("--extension, --no-extension and --metadata-file require per-extension");
    }
    if (per_extension) {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("per-extension does not accept --min or --max");
        }
        if (options.extension_set == options.extension_none) {
            throw std::invalid_argument("per-extension requires exactly one of --extension and --no-extension");
        }
        const std::string metadata_file = options.metadata_file.empty() ? "code_meta.csv" : options.metadata_file;
        return std::make_shared<PerExtensionFilter>(lang, options.extension, options.extension_none,
                                                            metadata_file);
    }
    if (name == "common-english-words") {
        if (!maximum.empty()) {
            throw std::invalid_argument("common-english-words only accepts --min");
        }
        return std::make_shared<CommonEnglishWordsFilter>(number_arg<std::int64_t>("--min", minimum, 2),
                                                                  !options.count_all);
    }
    if (name == "pornographic-urls") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("pornographic-urls does not accept --min or --max");
        }
        return std::make_shared<PornographicUrlsFilter>();
    }
    if (name == "substring") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("substring does not accept --min or --max");
        }
        if (!options.substring_set || options.position.empty()) {
            throw std::invalid_argument("substring requires --substring and --position");
        }
        return std::make_shared<SubstringFilter>(options.substring, options.position);
    }
    if (options.substring_set || !options.position.empty()) {
        throw std::invalid_argument("--substring and --position require substring");
    }
    if (name == "histogram") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("histogram does not accept --min or --max");
        }
        return std::make_shared<HistogramFilter>(
            lang, number_arg("--threshold", options.threshold, 0.8), options.cache_dir,
            options.threshold_char.empty() ? "]" : options.threshold_char);
    }
    if (!options.threshold.empty() || !options.cache_dir.empty() || !options.threshold_char.empty()) {
        throw std::invalid_argument("--threshold, --cache-dir and --threshold-char require histogram");
    }
    if (name == "word-count") {
        return std::make_shared<WordCountFilter>(number_arg<std::int64_t>("--min", minimum, 50),
                                                         number_arg<std::int64_t>("--max", maximum, 100000), lang);
    }
    if (name == "long-word") {
        if (!minimum.empty()) {
            throw std::invalid_argument("long-word only accepts --max");
        }
        return std::make_shared<LongWordFilter>(number_arg<std::int64_t>("--max", maximum, 1000), lang);
    }
    if (name == "mean-word-length") {
        return std::make_shared<MeanWordLengthFilter>(number_arg("--min", minimum, 3.0),
                                                              number_arg("--max", maximum, 10.0), lang);
    }
    const auto upper = [&](double fallback) {
        if (!minimum.empty()) {
            throw std::invalid_argument(name + " only accepts --max");
        }
        return number_arg("--max", maximum, fallback);
    };
    const auto lower = [&](double fallback) {
        if (!maximum.empty()) {
            throw std::invalid_argument(name + " only accepts --min");
        }
        return number_arg("--min", minimum, fallback);
    };
    if (name == "non-alpha-numeric") return std::make_shared<NonAlphaNumericFilter>(upper(0.25));
    if (name == "numbers") return std::make_shared<NumbersFilter>(upper(0.15));
    if (name == "white-space") return std::make_shared<WhiteSpaceFilter>(upper(0.25));
    if (name == "parentheses") return std::make_shared<ParenthesesFilter>(upper(0.1));
    if (name == "urls") return std::make_shared<UrlsFilter>(upper(0.2));
    if (name == "punctuation") return std::make_shared<PunctuationFilter>(upper(0.85));
    if (name == "repeated-lines") return std::make_shared<RepeatedLinesFilter>(lower(0.7));
    if (name == "repeated-paragraphs") return std::make_shared<RepeatedParagraphsFilter>(lower(0.7));
    if (name == "repeated-lines-by-char") return std::make_shared<RepeatedLinesByCharFilter>(lower(0.8));
    if (name == "repeated-paragraphs-by-char") return std::make_shared<RepeatedParagraphsByCharFilter>(lower(0.8));
    if (name == "symbols-to-words") return std::make_shared<SymbolsToWordsFilter>(upper(0.1), lang);
    if (name == "boilerplate") return std::make_shared<BoilerPlateStringFilter>(true, upper(0.4));
    if (name == "words-with-alphabets") return std::make_shared<WordsWithoutAlphabetsFilter>(lower(0.8), lang);
    if (name == "ellipsis") return std::make_shared<EllipsisFilter>(upper(0.3));
    if (name == "bullets") return std::make_shared<BulletsFilter>(upper(0.9));
    if (name == "num-lines") {
        return std::make_shared<NumberOfLinesOfCodeFilter>(number_arg<std::int64_t>("--min", minimum, 10),
                                                                     number_arg<std::int64_t>("--max", maximum, 20000));
    }
    if (name == "xml-header") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("xml-header does not accept --min or --max");
        }
        return std::make_shared<XMLHeaderFilter>(
            number_arg<std::int64_t>("--prefix-length", options.prefix_length, 100));
    }
    if (name == "alpha-filter") {
        return std::make_shared<AlphaFilter>(lower(0.25));
    }
    if (ngram_filter) {
        const auto n = options.ngram_size.empty() ? 2u : length_arg("--ngram-size", options.ngram_size);
        const auto cutoff = upper(0.2);
        if (name == "repeating-top-ngrams") {
            return std::make_shared<RepeatingTopNGramsFilter>(n, cutoff, lang);
        }
        return std::make_shared<RepeatingDuplicateNGramsFilter>(n, cutoff, lang);
    }
    // Filters whose upstream implementations need third-party runtimes this port does not bundle.
    const char* const unavailable[][2] = {
        {"python-comment-ratio", "comment_parser"},
        {"comment-ratio", "comment_parser"},
        {"tokenizer-fertility", "sentencepiece"},
        {"html-boilerplate", "BeautifulSoup"},
        {"token-count", "transformers"},
        {"fasttext-quality", "fasttext"},
        {"fasttext-lang-id", "fasttext"},
    };
    for (const auto& entry : unavailable) {
        if (name == entry[0]) {
            throw std::invalid_argument(std::string(name) + " requires the upstream " + entry[1] +
                                        " dependency and is not available in the C++ port");
        }
    }
    throw std::invalid_argument("missing or unknown --filter: " + name);
}

std::vector<ScoreFilter::Filter> english_heuristic_filters() {
    using namespace curator;
    // Order and thresholds from heuristic_filter_english_pipeline.yaml.
    return {
        std::make_shared<NonAlphaNumericFilter>(0.25),
        std::make_shared<SymbolsToWordsFilter>(0.1),
        std::make_shared<NumbersFilter>(0.15),
        std::make_shared<UrlsFilter>(0.2),
        std::make_shared<WhiteSpaceFilter>(0.25),
        std::make_shared<ParenthesesFilter>(0.1),
        std::make_shared<BoilerPlateStringFilter>(true, 0.4),
        std::make_shared<RepeatedLinesFilter>(0.7),
        std::make_shared<RepeatedParagraphsFilter>(0.7),
        std::make_shared<RepeatedLinesByCharFilter>(0.8),
        std::make_shared<RepeatedParagraphsByCharFilter>(0.8),
        std::make_shared<WordCountFilter>(50, 100000),
        std::make_shared<PunctuationFilter>(0.85),
        std::make_shared<WordsWithoutAlphabetsFilter>(0.8),
        std::make_shared<CommonEnglishWordsFilter>(2, true),
        std::make_shared<MeanWordLengthFilter>(3, 10),
        std::make_shared<LongWordFilter>(1000),
        std::make_shared<EllipsisFilter>(0.3),
        std::make_shared<RepeatingTopNGramsFilter>(2, 0.2),
        std::make_shared<RepeatingTopNGramsFilter>(3, 0.18),
        std::make_shared<RepeatingTopNGramsFilter>(4, 0.16),
        std::make_shared<RepeatingDuplicateNGramsFilter>(5, 0.15),
        std::make_shared<RepeatingDuplicateNGramsFilter>(6, 0.14),
        std::make_shared<RepeatingDuplicateNGramsFilter>(7, 0.13),
        std::make_shared<RepeatingDuplicateNGramsFilter>(8, 0.12),
        std::make_shared<RepeatingDuplicateNGramsFilter>(9, 0.11),
        std::make_shared<RepeatingDuplicateNGramsFilter>(10, 0.10),
        std::make_shared<BulletsFilter>(0.9),
    };
}
}  // namespace curator
