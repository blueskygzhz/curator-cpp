#ifndef CURATOR_STAGES_TEXT_FILTERS_FACTORY_H
#define CURATOR_STAGES_TEXT_FILTERS_FACTORY_H

#include <memory>
#include <string>
#include <vector>

#include "curator/stages/text/filters/score_filter.h"

namespace curator {

// Document-filter construction shared by the CLI (src/main.cc) and the stage registry
// (stages/registry.h), so a stage rebuilt on a worker from JSON config is the same filter the CLI
// would build from flags. Fields mirror the CLI's --filter group; empty strings mean "not given".
struct DocumentFilterOptions {
    std::string name;
    std::string minimum;
    std::string maximum;
    std::string score_field;
    std::string ngram_size;
    std::string prefix_length;
    std::string extension;
    std::string metadata_file;
    std::string substring;
    std::string position;
    std::string threshold;
    std::string cache_dir;
    std::string threshold_char;
    bool invert = false;
    // Set by the CLI when --score-field was given; the score_field string is shared with the stage
    // config, write_score only records whether the user asked for it.
    bool write_score = false;
    bool count_all = false;
    bool extension_set = false;
    bool extension_none = false;
    bool substring_set = false;
};

// Builds the filter named by options.name (the CLI's --filter vocabulary). Throws
// std::invalid_argument with the CLI's messages for missing/unknown filters, unsupported options
// and filters whose upstream implementation needs a dependency this port does not bundle.
ScoreFilter::Filter make_document_filter(const DocumentFilterOptions& options,
                                         const std::string& lang = "en");

// The English heuristic chain (heuristic_filter_english_pipeline.yaml order and thresholds).
std::vector<ScoreFilter::Filter> english_heuristic_filters();

}  // namespace curator

#endif
