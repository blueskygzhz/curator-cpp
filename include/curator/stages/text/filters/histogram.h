#ifndef CURATOR_STAGES_TEXT_FILTERS_HISTOGRAM_H
#define CURATOR_STAGES_TEXT_FILTERS_HISTOGRAM_H

#include <string>
#include <vector>

#include "curator/stages/text/filters/doc_filter.h"

namespace curator {

// Port of upstream filters/histogram/histogram.py HistogramFilter. Local histogram files only:
// the upstream cache download is not supported (see README deviations).
class HistogramFilter : public DocumentFilter {
public:
    HistogramFilter(const std::string& lang, double threshold = 0.8, const std::string& cache_dir = "",
                    const std::string& threshold_char = "]");
    const char* name() const override { return "histogram"; }
    Score score_document(const std::string& text) const override;
    bool keep_document(const Score& score) const override;

private:
    std::vector<unsigned> histogram_;  // Sorted, deduplicated set of trusted code points.
    double threshold_;
};

}  // namespace curator

#endif
