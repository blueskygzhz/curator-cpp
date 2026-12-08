#include "curator/stages/deduplication/exact_dedup.h"
#include "curator/backends/local.h"
#include "curator/backends/utils.h"
#include "curator/stages/text/filters/score_filter.h"
#include "curator/stages/text/filters/heuristic.h"
#include "curator/stages/text/filters/code.h"
#include "curator/stages/text/filters/histogram.h"
#include "curator/stages/text/filters/per_extension.h"
#include "curator/stages/text/modifiers/c4.h"
#include "curator/stages/text/modifiers/fasttext_label.h"
#include "curator/stages/text/modifiers/string.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <limits>
#include <locale>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace {

void usage(std::ostream& out) {
    out << "Usage: curator-cpp score-filter --filter FILTER [--min N] [--max N] [--score-field NAME] [--invert]\n"
        << "       [--filter FILTER [--min N] [--max N] [--score-field NAME] [--invert]]...\n"
        << "       or: curator-cpp score-filter --preset english\n"
        << "       [--text-field NAME] [--lang CODE]\n"
        << "       [--input PATH]... [--input-field NAME]... [--output-field NAME]... [--force-ascii]\n"
        << "       FILTER: word-count, long-word, mean-word-length, non-alpha-numeric, numbers,\n"
        << "               white-space, parentheses, urls, punctuation, repeated-lines,\n"
        << "               repeated-paragraphs, repeated-lines-by-char, repeated-paragraphs-by-char,\n"
        << "               symbols-to-words, boilerplate, words-with-alphabets, common-english-words,\n"
        << "               ellipsis, bullets, repeating-top-ngrams, repeating-duplicate-ngrams,\n"
        << "               num-lines, xml-header, alpha-filter, per-extension, pornographic-urls,\n"
        << "               substring (--substring TEXT --position prefix|suffix|any), histogram\n"
        << "       Use --ngram-size N with either n-gram filter, and --count-all with common-english-words.\n"
        << "       Use --prefix-length N with xml-header.\n"
        << "       Use --extension NAME (or --no-extension) and --metadata-file PATH with per-extension.\n"
        << "       Use --threshold N, --cache-dir PATH and --threshold-char C with histogram.\n"
        << "       curator-cpp modify --modifier NAME [options] [--modifier NAME [options]]...\n"
        << "       [--text-field NAME] [--result-field NAME]\n"
        << "       [--input PATH]... [--input-field NAME]... [--output-field NAME]... [--force-ascii]\n"
        << "       MODIFIER: line-remover (--pattern TEXT)..., quotation-remover, url-remover,\n"
        << "                 markdown-remover, newline-normalizer, fasttext-label (--label TEXT),\n"
        << "                 boilerplate-string,\n"
        << "                 slicer (--left-index N | --left-text TEXT, --right-index N | --right-text TEXT,\n"
        << "                         --include-left | --exclude-left, --include-right | --exclude-right,\n"
        << "                         --strip | --no-strip)\n"
        << "       curator-cpp normalize-newlines [--text-field NAME] [--input PATH]...\n"
        << "       curator-cpp backends [--merge BASE.json] [--override OVERRIDE.json]\n"
        << "       curator-cpp exact-dedup (--id-field NAME | --id-registry PATH)\n"
        << "       [--normalize-text] [--text-field NAME] [--input PATH]...\n"
        << "       curator-cpp remove-duplicates --ids-to-remove PATH [--id-field NAME]\n"
        << "       [--duplicate-id-field NAME] [--id-registry PATH] [--drop-id-field]\n"
        << "       [--input PATH]... [--input-field NAME]... [--output-field NAME]... [--force-ascii]\n"
        << "       curator-cpp [--text-field NAME] [--min-length N] [--max-length N] [--dedup]\n"
        << "Read UTF-8 JSONL and write results to stdout. exact-dedup writes removal IDs only.\n"
        << "The last form is a C++-only streaming extension.\n"
        << "  --text-field NAME  Top-level string field (default: text)\n"
        << "  --min-length N     Minimum number of Unicode code points, inclusive\n"
        << "  --max-length N     Maximum number of Unicode code points, inclusive\n"
        << "  --dedup            Keep the first record for each exact text value\n"
        << "  --help             Show this message\n";
}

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

struct FilterOptions {
    std::string name, minimum, maximum, score_field, ngram_size, prefix_length, extension, metadata_file;
    std::string substring, position, threshold, cache_dir, threshold_char;
    bool invert = false;
    bool write_score = false;
    bool count_all = false;
    bool extension_set = false;
    bool extension_none = false;
    bool substring_set = false;
};

curator::ScoreFilter::Filter make_filter(const FilterOptions& options, const std::string& lang) {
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
        return std::make_shared<curator::PerExtensionFilter>(lang, options.extension, options.extension_none,
                                                            metadata_file);
    }
    if (name == "common-english-words") {
        if (!maximum.empty()) {
            throw std::invalid_argument("common-english-words only accepts --min");
        }
        return std::make_shared<curator::CommonEnglishWordsFilter>(number_arg<std::int64_t>("--min", minimum, 2),
                                                                  !options.count_all);
    }
    if (name == "pornographic-urls") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("pornographic-urls does not accept --min or --max");
        }
        return std::make_shared<curator::PornographicUrlsFilter>();
    }
    if (name == "substring") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("substring does not accept --min or --max");
        }
        if (!options.substring_set || options.position.empty()) {
            throw std::invalid_argument("substring requires --substring and --position");
        }
        return std::make_shared<curator::SubstringFilter>(options.substring, options.position);
    }
    if (options.substring_set || !options.position.empty()) {
        throw std::invalid_argument("--substring and --position require substring");
    }
    if (name == "histogram") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("histogram does not accept --min or --max");
        }
        return std::make_shared<curator::HistogramFilter>(
            lang, number_arg("--threshold", options.threshold, 0.8), options.cache_dir,
            options.threshold_char.empty() ? "]" : options.threshold_char);
    }
    if (!options.threshold.empty() || !options.cache_dir.empty() || !options.threshold_char.empty()) {
        throw std::invalid_argument("--threshold, --cache-dir and --threshold-char require histogram");
    }
    if (name == "word-count") {
        return std::make_shared<curator::WordCountFilter>(number_arg<std::int64_t>("--min", minimum, 50),
                                                         number_arg<std::int64_t>("--max", maximum, 100000), lang);
    }
    if (name == "long-word") {
        if (!minimum.empty()) {
            throw std::invalid_argument("long-word only accepts --max");
        }
        return std::make_shared<curator::LongWordFilter>(number_arg<std::int64_t>("--max", maximum, 1000), lang);
    }
    if (name == "mean-word-length") {
        return std::make_shared<curator::MeanWordLengthFilter>(number_arg("--min", minimum, 3.0),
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
    if (name == "non-alpha-numeric") return std::make_shared<curator::NonAlphaNumericFilter>(upper(0.25));
    if (name == "numbers") return std::make_shared<curator::NumbersFilter>(upper(0.15));
    if (name == "white-space") return std::make_shared<curator::WhiteSpaceFilter>(upper(0.25));
    if (name == "parentheses") return std::make_shared<curator::ParenthesesFilter>(upper(0.1));
    if (name == "urls") return std::make_shared<curator::UrlsFilter>(upper(0.2));
    if (name == "punctuation") return std::make_shared<curator::PunctuationFilter>(upper(0.85));
    if (name == "repeated-lines") return std::make_shared<curator::RepeatedLinesFilter>(lower(0.7));
    if (name == "repeated-paragraphs") return std::make_shared<curator::RepeatedParagraphsFilter>(lower(0.7));
    if (name == "repeated-lines-by-char") return std::make_shared<curator::RepeatedLinesByCharFilter>(lower(0.8));
    if (name == "repeated-paragraphs-by-char") return std::make_shared<curator::RepeatedParagraphsByCharFilter>(lower(0.8));
    if (name == "symbols-to-words") return std::make_shared<curator::SymbolsToWordsFilter>(upper(0.1), lang);
    if (name == "boilerplate") return std::make_shared<curator::BoilerPlateStringFilter>(true, upper(0.4));
    if (name == "words-with-alphabets") return std::make_shared<curator::WordsWithoutAlphabetsFilter>(lower(0.8), lang);
    if (name == "ellipsis") return std::make_shared<curator::EllipsisFilter>(upper(0.3));
    if (name == "bullets") return std::make_shared<curator::BulletsFilter>(upper(0.9));
    if (name == "num-lines") {
        return std::make_shared<curator::NumberOfLinesOfCodeFilter>(number_arg<std::int64_t>("--min", minimum, 10),
                                                                     number_arg<std::int64_t>("--max", maximum, 20000));
    }
    if (name == "xml-header") {
        if (!minimum.empty() || !maximum.empty()) {
            throw std::invalid_argument("xml-header does not accept --min or --max");
        }
        return std::make_shared<curator::XMLHeaderFilter>(
            number_arg<std::int64_t>("--prefix-length", options.prefix_length, 100));
    }
    if (name == "alpha-filter") {
        return std::make_shared<curator::AlphaFilter>(lower(0.25));
    }
    if (ngram_filter) {
        const auto n = options.ngram_size.empty() ? 2u : length_arg("--ngram-size", options.ngram_size);
        const auto cutoff = upper(0.2);
        if (name == "repeating-top-ngrams") {
            return std::make_shared<curator::RepeatingTopNGramsFilter>(n, cutoff, lang);
        }
        return std::make_shared<curator::RepeatingDuplicateNGramsFilter>(n, cutoff, lang);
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

std::vector<curator::ScoreFilter::Filter> english_filters() {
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

int score_filter_main(int argc, char** argv) {
    std::vector<FilterOptions> options(1);
    std::vector<curator::ScoreFilter::Filter> filters;
    std::vector<bool> invert;
    std::string text_field = "text", lang = "en", preset;
    std::vector<std::string> score_fields, input_paths, input_fields, output_fields;
    bool force_ascii = false;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option == "--invert" || option == "--count-all" || option == "--no-extension") {
                if (option == "--invert") {
                    options.back().invert = true;
                } else if (option == "--count-all") {
                    options.back().count_all = true;
                } else {
                    options.back().extension_none = true;
                }
                continue;
            }
            if (option == "--force-ascii") {
                force_ascii = true;
                continue;
            }
            if (++i == argc) {
                throw std::invalid_argument("missing value for " + option);
            }
            const std::string value = argv[i];
            if (option == "--input" && !value.empty()) {
                input_paths.push_back(value);
            } else if (option == "--input-field") {
                input_fields.push_back(value);
            } else if (option == "--output-field") {
                output_fields.push_back(value);
            } else if (option == "--preset" && !value.empty() && preset.empty()) {
                preset = value;
            } else if (option == "--ngram-size" && !value.empty()) {
                options.back().ngram_size = value;
            } else if (option == "--prefix-length" && !value.empty()) {
                options.back().prefix_length = value;
            } else if (option == "--extension") {
                options.back().extension = value;
                options.back().extension_set = true;
            } else if (option == "--substring") {
                options.back().substring = value;
                options.back().substring_set = true;
            } else if (option == "--position" && !value.empty()) {
                options.back().position = value;
            } else if (option == "--threshold" && !value.empty()) {
                options.back().threshold = value;
            } else if (option == "--cache-dir" && !value.empty()) {
                options.back().cache_dir = value;
            } else if (option == "--threshold-char") {
                options.back().threshold_char = value;
            } else if (option == "--metadata-file" && !value.empty()) {
                options.back().metadata_file = value;
            } else if (option == "--filter" && !value.empty()) {
                if (!options.back().name.empty()) {
                    options.emplace_back();
                }
                options.back().name = value;
            } else if (option == "--min" && !value.empty()) {
                options.back().minimum = value;
            } else if (option == "--max" && !value.empty()) {
                options.back().maximum = value;
            } else if (option == "--lang") {
                lang = value;
            } else if (option == "--text-field") {
                text_field = value;
            } else if (option == "--score-field") {
                options.back().score_field = value;
                options.back().write_score = true;
            } else {
                throw std::invalid_argument("invalid option or value: " + option);
            }
        }
        if (preset.empty()) {
            for (const auto& filter_options : options) {
                filters.push_back(make_filter(filter_options, lang));
                invert.push_back(filter_options.invert);
                if (filter_options.write_score) {
                    score_fields.push_back(filter_options.score_field);
                }
            }
        } else {
            const auto& custom = options.front();
            if (preset != "english") {
                throw std::invalid_argument("unknown preset: " + preset);
            }
            if (!custom.name.empty() || !custom.minimum.empty() || !custom.maximum.empty() || !custom.ngram_size.empty() ||
                !custom.prefix_length.empty() || custom.extension_set || custom.extension_none ||
                !custom.metadata_file.empty() || custom.substring_set || !custom.position.empty() ||
                !custom.threshold.empty() || !custom.cache_dir.empty() || !custom.threshold_char.empty() ||
                custom.invert || custom.write_score || custom.count_all || lang != "en") {
                throw std::invalid_argument("--preset english cannot be combined with manual filter settings");
            }
            filters = english_filters();
            invert.push_back(false);
        }
        if (!score_fields.empty() && score_fields.size() != filters.size()) {
            throw std::invalid_argument("provide --score-field for every filter, or none");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }

    try {
        auto batch = input_paths.empty()
            ? (input_fields.empty() ? curator::read_jsonl(std::cin)
                                    : curator::read_jsonl(std::cin, input_fields, &std::cerr))
            : (input_fields.empty() ? curator::read_jsonl_files(input_paths)
                                    : curator::read_jsonl_files(input_paths, input_fields, &std::cerr));
        if (preset.empty()) {
            const curator::ScoreFilter stage(std::move(filters), {text_field}, std::move(score_fields), std::move(invert));
            batch = stage.process(std::move(batch));
        } else {
            for (const auto& filter : filters) {
                if (batch.records.empty()) {
                    break;
                }
                batch = curator::ScoreFilter(filter, text_field).process(std::move(batch));
            }
        }
        curator::write_jsonl(batch, std::cout, output_fields.empty() ? batch.columns : output_fields, force_ascii);
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}

void write_registry(const std::string& path, const std::string& json) {
    auto* output = std::fopen(path.c_str(), "wbx");
    if (!output) {
        throw std::runtime_error("cannot create ID registry (will not overwrite): " + path);
    }
    const bool wrote = std::fwrite(json.data(), 1, json.size(), output) == json.size();
    const int closed = std::fclose(output);
    if (!wrote || closed != 0) {
        throw std::runtime_error("cannot write ID registry: " + path);
    }
}

int normalize_newlines_main(int argc, char** argv) {
    std::string text_field = "text";
    std::vector<std::string> paths;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option != "--text-field" && option != "--input") {
                throw std::invalid_argument("unknown option: " + option);
            }
            if (++i == argc || argv[i][0] == '\0') {
                throw std::invalid_argument("missing value for " + option);
            }
            if (option == "--text-field") {
                text_field = argv[i];
            } else {
                paths.push_back(argv[i]);
            }
        }
    } catch (const std::invalid_argument& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }
    try {
        auto batch = paths.empty() ? curator::read_jsonl(std::cin) : curator::read_jsonl_files(paths);
        curator::write_jsonl(curator::NewlineNormalizer().process(std::move(batch), text_field), std::cout);
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}

int exact_dedup_main(int argc, char** argv) {
    std::string id_field, registry, text_field = "text";
    std::vector<std::string> paths;
    bool normalize_text = false;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option == "--normalize-text") {
                normalize_text = true;
                continue;
            }
            if (option != "--id-field" && option != "--id-registry" && option != "--text-field" && option != "--input") {
                throw std::invalid_argument("unknown option: " + option);
            }
            if (++i == argc || argv[i][0] == '\0') {
                throw std::invalid_argument("missing value for " + option);
            }
            if (option == "--id-field") {
                id_field = argv[i];
            } else if (option == "--id-registry") {
                registry = argv[i];
            } else if (option == "--text-field") {
                text_field = argv[i];
            } else {
                paths.push_back(argv[i]);
            }
        }
        if (id_field.empty() == registry.empty()) {
            throw std::invalid_argument("specify either --id-field or --id-registry");
        }
        if (id_field == text_field) {
            throw std::invalid_argument("--id-field must differ from --text-field");
        }
        if (!registry.empty() && paths.empty()) {
            throw std::invalid_argument("--id-registry requires explicit --input paths");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }
    try {
        auto batch = paths.empty() ? curator::read_jsonl(std::cin) : curator::read_jsonl_files(paths);
        curator::DocumentBatch removals;
        if (registry.empty()) {
            removals = curator::exact_duplicate_ids(batch, id_field, text_field, normalize_text);
        } else {
            auto result = curator::exact_duplicate_ids_auto(std::move(batch), paths, text_field, normalize_text);
            write_registry(registry, result.id_registry_json);
            removals = std::move(result.removal_ids);
        }
        if (!removals.records.empty()) {
            curator::write_jsonl(removals, std::cout);
        }
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}

int remove_duplicates_main(int argc, char** argv) {
    std::string ids_path, registry_path, id_field = "_curator_dedup_id", duplicate_id_field = "id";
    std::vector<std::string> paths, input_fields, output_fields;
    bool drop_id_field = false, force_ascii = false;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option == "--drop-id-field" || option == "--force-ascii") {
                if (option == "--drop-id-field") {
                    drop_id_field = true;
                } else {
                    force_ascii = true;
                }
                continue;
            }
            if (++i == argc || argv[i][0] == '\0') {
                throw std::invalid_argument("missing value for " + option);
            }
            const std::string value = argv[i];
            if (option == "--ids-to-remove") {
                ids_path = value;
            } else if (option == "--id-field") {
                id_field = value;
            } else if (option == "--duplicate-id-field") {
                duplicate_id_field = value;
            } else if (option == "--id-registry") {
                registry_path = value;
            } else if (option == "--input") {
                paths.push_back(value);
            } else if (option == "--input-field") {
                input_fields.push_back(value);
            } else if (option == "--output-field") {
                output_fields.push_back(value);
            } else {
                throw std::invalid_argument("unknown option: " + option);
            }
        }
        if (ids_path.empty()) {
            throw std::invalid_argument("--ids-to-remove is required");
        }
        if (!registry_path.empty() && paths.empty()) {
            throw std::invalid_argument("--id-registry requires explicit --input paths");
        }
        if (drop_id_field && std::find(output_fields.begin(), output_fields.end(), id_field) != output_fields.end()) {
            throw std::invalid_argument("cannot output the ID column with --drop-id-field");
        }
    } catch (const std::invalid_argument& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }

    try {
        std::ifstream ids_input(ids_path, std::ios::binary);
        if (!ids_input) {
            throw std::runtime_error("cannot open removal ID list: " + ids_path);
        }
        const auto ids = curator::read_jsonl_allow_empty(ids_input);
        auto batch = paths.empty()
            ? (input_fields.empty() ? curator::read_jsonl(std::cin) : curator::read_jsonl(std::cin, input_fields, &std::cerr))
            : (input_fields.empty() ? curator::read_jsonl_files(paths) : curator::read_jsonl_files(paths, input_fields, &std::cerr));
        if (!registry_path.empty()) {
            std::ifstream registry(registry_path, std::ios::binary);
            if (!registry) {
                throw std::runtime_error("cannot open ID registry: " + registry_path);
            }
            std::ostringstream json;
            json << registry.rdbuf();
            if (!json) {
                throw std::runtime_error("cannot read ID registry: " + registry_path);
            }
            batch = curator::assign_dedup_ids(std::move(batch), paths, json.str());
        }
        batch = curator::remove_duplicate_ids(std::move(batch), ids, id_field, duplicate_id_field, drop_id_field);
        curator::write_jsonl(batch, std::cout, output_fields.empty() ? batch.columns : output_fields, force_ascii);
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}

struct ModifySpec {
    std::string name;
    std::vector<std::string> patterns;
    bool left_index = false, left_text = false, right_index = false, right_text = false;
    long long left_value = 0, right_value = 0;
    std::string left_string, right_string;
    std::string label;
    bool include_left = true, include_right = true, strip = true;
    bool slicer_option = false;
    bool label_set = false;
};

std::shared_ptr<curator::DocumentModifier> make_modifier(const ModifySpec& spec) {
    if (spec.label_set && spec.name != "fasttext-label") {
        throw std::invalid_argument("--label requires fasttext-label");
    }
    if (spec.name == "fasttext-label") {
        if (!spec.label_set) {
            throw std::invalid_argument("fasttext-label requires --label");
        }
        if (!spec.patterns.empty()) {
            throw std::invalid_argument("fasttext-label does not accept --pattern");
        }
        return std::make_shared<curator::FastTextLabelModifier>(spec.label);
    }
    if (spec.name == "unicode-reformatter") {
        throw std::invalid_argument(
            "unicode-reformatter requires the upstream ftfy dependency and is not available in the C++ port");
    }
    if (spec.name == "slicer") {
        if (!spec.patterns.empty()) {
            throw std::invalid_argument("slicer does not accept --pattern");
        }
        if (spec.left_index && spec.left_text) {
            throw std::invalid_argument("slicer accepts only one of --left-index and --left-text");
        }
        if (spec.right_index && spec.right_text) {
            throw std::invalid_argument("slicer accepts only one of --right-index and --right-text");
        }
        curator::SlicerBound left;
        if (spec.left_index) {
            left = curator::SlicerBound(curator::SlicerBound::Kind::Index, spec.left_value, "");
        } else if (spec.left_text) {
            left = curator::SlicerBound(curator::SlicerBound::Kind::Text, 0, spec.left_string);
        }
        curator::SlicerBound right;
        if (spec.right_index) {
            right = curator::SlicerBound(curator::SlicerBound::Kind::Index, spec.right_value, "");
        } else if (spec.right_text) {
            right = curator::SlicerBound(curator::SlicerBound::Kind::Text, 0, spec.right_string);
        }
        return std::make_shared<curator::Slicer>(left, right, spec.include_left, spec.include_right, spec.strip);
    }
    if (spec.slicer_option) {
        throw std::invalid_argument(spec.name + " does not accept slicer options");
    }
    if (spec.name == "line-remover") {
        return std::make_shared<curator::LineRemover>(spec.patterns);
    }
    if (!spec.patterns.empty()) {
        throw std::invalid_argument(spec.name + " does not accept --pattern");
    }
    if (spec.name == "quotation-remover") {
        return std::make_shared<curator::QuotationRemover>();
    }
    if (spec.name == "url-remover") {
        return std::make_shared<curator::UrlRemover>();
    }
    if (spec.name == "markdown-remover") {
        return std::make_shared<curator::MarkdownRemover>();
    }
    if (spec.name == "newline-normalizer") {
        return std::make_shared<curator::NewlineNormalizerModifier>();
    }
    if (spec.name == "boilerplate-string") {
        return std::make_shared<curator::BoilerPlateStringModifier>();
    }
    if (spec.name != "slicer") {
        throw std::invalid_argument("unknown modifier: " + spec.name);
    }
    throw std::logic_error("unreachable modifier branch");
}

int modify_main(int argc, char** argv) {
    std::vector<ModifySpec> specs(1);
    std::string text_field = "text", result_field;
    std::vector<std::string> paths, input_fields, output_fields;
    bool force_ascii = false;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option == "--include-left" || option == "--exclude-left" || option == "--include-right" ||
                option == "--exclude-right" || option == "--strip" || option == "--no-strip" ||
                option == "--force-ascii") {
                auto& spec = specs.back();
                spec.slicer_option = spec.slicer_option || option != "--force-ascii";
                if (option == "--include-left") spec.include_left = true;
                else if (option == "--exclude-left") spec.include_left = false;
                else if (option == "--include-right") spec.include_right = true;
                else if (option == "--exclude-right") spec.include_right = false;
                else if (option == "--strip") spec.strip = true;
                else if (option == "--no-strip") spec.strip = false;
                else force_ascii = true;
                continue;
            }
            if (++i == argc) {
                throw std::invalid_argument("missing value for " + option);
            }
            const std::string value = argv[i];
            const bool text_value = option == "--pattern" || option == "--left-text" || option == "--right-text" ||
                                    option == "--label";
            if (!text_value && value.empty()) {
                throw std::invalid_argument("missing value for " + option);
            }
            auto& spec = specs.back();
            if (option == "--modifier") {
                if (!spec.name.empty()) {
                    specs.emplace_back();
                }
                specs.back().name = value;
            } else if (option == "--label") {
                spec.label = value;
                spec.label_set = true;
            } else if (option == "--pattern") {
                spec.patterns.push_back(value);
            } else if (option == "--left-index" || option == "--right-index") {
                const auto index = number_arg<long long>(option, value, 0);
                if (value.empty()) {
                    throw std::invalid_argument("missing value for " + option);
                }
                spec.slicer_option = true;
                if (option == "--left-index") {
                    spec.left_index = true;
                    spec.left_value = index;
                } else {
                    spec.right_index = true;
                    spec.right_value = index;
                }
            } else if (option == "--left-text" || option == "--right-text") {
                spec.slicer_option = true;
                if (option == "--left-text") {
                    spec.left_text = true;
                    spec.left_string = value;
                } else {
                    spec.right_text = true;
                    spec.right_string = value;
                }
            } else if (option == "--text-field") {
                text_field = value;
            } else if (option == "--result-field") {
                result_field = value;
            } else if (option == "--input") {
                paths.push_back(value);
            } else if (option == "--input-field") {
                input_fields.push_back(value);
            } else if (option == "--output-field") {
                output_fields.push_back(value);
            } else {
                throw std::invalid_argument("unknown option: " + option);
            }
        }
        std::vector<std::shared_ptr<curator::DocumentModifier>> modifiers;
        for (const auto& spec : specs) {
            if (spec.name.empty()) {
                throw std::invalid_argument("--modifier is required");
            }
            modifiers.push_back(make_modifier(spec));
        }
        if (text_field.empty()) {
            throw std::invalid_argument("--text-field must not be empty");
        }
        if (result_field == text_field) {
            result_field.clear();
        }
        if (paths.empty() && !input_fields.empty() && input_fields.size() > 1) {
            throw std::invalid_argument("stdin input accepts a single --input-field projection");
        }

        auto batch = paths.empty()
            ? (input_fields.empty() ? curator::read_jsonl(std::cin) : curator::read_jsonl(std::cin, input_fields, &std::cerr))
            : (input_fields.empty() ? curator::read_jsonl_files(paths)
                                    : curator::read_jsonl_files(paths, input_fields, &std::cerr));
        const std::string target = result_field.empty() ? text_field : result_field;
        for (const auto& modifier : modifiers) {
            batch = modifier->modify_batch(std::move(batch), text_field, target);
            text_field = target;
        }
        curator::write_jsonl(batch, std::cout, output_fields.empty() ? batch.columns : output_fields, force_ascii);
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
    } catch (const std::invalid_argument& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}

}  // namespace

// backends/utils.py pure-logic entry point: deep-merge two executor configs
// (backends/utils.py merge_executor_configs) and report the env_vars override
// warning (warn_on_env_var_override) on stderr. The merged config JSON is
// written to stdout; both flags are optional (missing = upstream None).
int backends_main(int argc, char** argv) {
    std::string base_path, override_path;
    try {
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option != "--merge" && option != "--override") {
                throw std::invalid_argument("unknown option: " + option);
            }
            if (++i == argc || argv[i][0] == '\0') {
                throw std::invalid_argument("missing value for " + option);
            }
            if (option == "--merge") {
                base_path = argv[i];
            } else {
                override_path = argv[i];
            }
        }
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }

    try {
        const auto read_config = [](const std::string& path) {
            std::ifstream in(path.c_str());
            if (!in) {
                throw std::invalid_argument("cannot read config file: " + path);
            }
            std::ostringstream buffer;
            buffer << in.rdbuf();
            return buffer.str();
        };
        curator::JsonMap base, override_config;
        const curator::JsonMap* base_ptr = nullptr;
        const curator::JsonMap* override_ptr = nullptr;
        if (!base_path.empty()) {
            base = curator::decode_json_object(read_config(base_path));
            base_ptr = &base;
        }
        if (!override_path.empty()) {
            override_config = curator::decode_json_object(read_config(override_path));
            override_ptr = &override_config;
        }
        const curator::JsonMap merged = curator::merge_executor_configs(base_ptr, override_ptr);

        std::string warning;
        curator::warn_on_env_var_override(base_ptr, &merged, &warning);
        if (!warning.empty()) {
            std::cerr << warning << '\n';
        }

        std::string out = "{";
        bool first = true;
        for (const auto& entry : merged) {
            if (!first) {
                out += ",";
            }
            first = false;
            out += curator::encode_json_string(entry.first);
            out += ":";
            out += entry.second;
        }
        out += "}";
        std::cout << out << '\n';
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 2;
    }
    return 0;
}

int main(int argc, char** argv) {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    if (argc > 1 && std::string(argv[1]) == "score-filter") {
        return score_filter_main(argc, argv);
    }
    if (argc > 1 && std::string(argv[1]) == "exact-dedup") {
        return exact_dedup_main(argc, argv);
    }
    if (argc > 1 && std::string(argv[1]) == "remove-duplicates") {
        return remove_duplicates_main(argc, argv);
    }
    if (argc > 1 && std::string(argv[1]) == "modify") {
        return modify_main(argc, argv);
    }
    if (argc > 1 && std::string(argv[1]) == "normalize-newlines") {
        return normalize_newlines_main(argc, argv);
    }
    if (argc > 1 && std::string(argv[1]) == "backends") {
        return backends_main(argc, argv);
    }
    std::string text_field = "text";
    std::size_t minimum = 0;
    std::size_t maximum = std::numeric_limits<std::size_t>::max();
    bool dedup = false;
    curator::LocalPipeline pipeline;

    try {
        for (int i = 1; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help") {
                usage(std::cout);
                return 0;
            }
            if (option == "--dedup") {
                dedup = true;
                continue;
            }
            if (option != "--text-field" && option != "--min-length" && option != "--max-length") {
                throw std::invalid_argument("unknown option: " + option);
            }
            if (++i == argc) {
                throw std::invalid_argument("missing value for " + option);
            }
            if (option == "--text-field") {
                text_field = argv[i];
                if (text_field.empty()) {
                    throw std::invalid_argument("text field must not be empty");
                }
            } else if (option == "--min-length") {
                minimum = length_arg(option, argv[i]);
            } else {
                maximum = length_arg(option, argv[i]);
            }
        }
        pipeline.add_stage(std::unique_ptr<curator::Stage>(new curator::TextLengthFilter(minimum, maximum)));
        if (dedup) {
            pipeline.add_stage(std::unique_ptr<curator::Stage>(new curator::ExactDeduplication()));
        }
    } catch (const std::invalid_argument& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        usage(std::cerr);
        return 2;
    }

    try {
        const auto stats = pipeline.run(std::cin, std::cout, text_field);
        if (!std::cout.flush()) {
            throw std::runtime_error("failed to flush JSONL output");
        }
        std::cerr << "read=" << stats.read << " written=" << stats.written
                  << " dropped=" << stats.read - stats.written << '\n';
    } catch (const std::exception& error) {
        std::cerr << "curator-cpp: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
