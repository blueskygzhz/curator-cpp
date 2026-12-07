#ifndef CURATOR_STAGES_TEXT_FILTERS_CODE_H
#define CURATOR_STAGES_TEXT_FILTERS_CODE_H

#include <cstdint>
#include <string>

#include "curator/stages/text/filters/doc_filter.h"

namespace curator {

// Pure filters from upstream filters/heuristic/code/code.py (PerExtensionFilter lives in
// per_extension.h like the upstream per-extension module split).
class NumberOfLinesOfCodeFilter : public DocumentFilter {
public:
    explicit NumberOfLinesOfCodeFilter(std::int64_t min_lines = 10, std::int64_t max_lines = 20000);
    const char* name() const override { return "num_lines"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::int64_t min_lines_;
    std::int64_t max_lines_;
};

class XMLHeaderFilter : public DocumentFilter {
public:
    explicit XMLHeaderFilter(std::int64_t char_prefix_search_length = 100);
    const char* name() const override { return "xml_header"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::int64_t char_prefix_search_length_;
};

class AlphaFilter : public DocumentFilter {
public:
    explicit AlphaFilter(double min_alpha_ratio = 0.25);
    const char* name() const override { return "alpha_filter"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    double min_alpha_ratio_;
};

}  // namespace curator

#endif
