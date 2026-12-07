#ifndef CURATOR_STAGES_TEXT_FILTERS_PER_EXTENSION_H
#define CURATOR_STAGES_TEXT_FILTERS_PER_EXTENSION_H

#include <map>
#include <string>

#include "curator/stages/text/filters/doc_filter.h"

namespace curator {

// Port of upstream PerExtensionFilter (filters/heuristic/code/code.py). See the source file
// header for the deliberate deviations (stderr diagnostics, UTF-8 decoding, CPython 3.10
// semantics, exit codes).
class PerExtensionFilter : public DocumentFilter {
public:
    PerExtensionFilter(const std::string& lang, const std::string& extension,
                       const std::string& metadata_file = "code_meta.csv");
    // Mirrors the upstream constructor argument that may be None.
    PerExtensionFilter(const std::string& lang, const std::string& extension, bool extension_is_none,
                       const std::string& metadata_file);
    const char* name() const override { return "per_extension_filter"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    struct Params {
        Params() : include(false), has_line_max(false), line_max_negative(false), has_line_mean(false),
                   has_alphanum(false), alphanum_frac(0), has_alphabetic(false), alphabetic_frac(0) {}
        bool include;
        bool has_line_max;
        bool line_max_negative;
        std::string line_max_digits;  // Normalized decimal magnitude, "0" for zero.
        bool has_line_mean;
        bool has_alphanum;
        double alphanum_frac;
        bool has_alphabetic;
        double alphabetic_frac;
    };
    struct Key {
        Key() : lang_none(false), ext_none(false) {}
        bool lang_none;
        std::string lang;
        bool ext_none;
        std::string ext;
        bool operator<(const Key& other) const;
    };

    const Params* find(const Key& key) const;
    static std::string format_language(const std::string& lang);

    std::map<Key, Params> entries_;
    std::string lang_;
    std::string extension_;
    bool extension_none_;
};

}  // namespace curator

#endif
