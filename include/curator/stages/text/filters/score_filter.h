#ifndef CURATOR_STAGES_TEXT_FILTERS_SCORE_FILTER_H
#define CURATOR_STAGES_TEXT_FILTERS_SCORE_FILTER_H

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "curator/tasks/document.h"

namespace curator {

class DocumentFilter;  // filters/doc_filter.h

// Upstream filters/score_filter.py Score: preserves int vs float type like the Python score.
class Score {
public:
    explicit Score(std::int64_t value) : integer_(value), real_(0), integral_(true) {}
    explicit Score(double value) : integer_(0), real_(value), integral_(false) {}
    long double value() const;
    std::string to_json() const;

private:
    std::int64_t integer_;
    double real_;
    bool integral_;
};

// Upstream filters/score_filter.py ScoreFilter.
class ScoreFilter {
public:
    using Filter = std::shared_ptr<const DocumentFilter>;

    explicit ScoreFilter(Filter filter, const std::string& text_field = "text");
    ScoreFilter(Filter filter, const std::string& text_field, const std::string& score_field,
                bool invert = false);
    explicit ScoreFilter(std::vector<Filter> filters, std::vector<std::string> text_fields = {"text"},
                         std::vector<std::string> score_fields = {}, std::vector<bool> invert = {false});
    const std::string& name() const { return name_; }
    DocumentBatch process(DocumentBatch batch) const;

private:
    std::vector<Filter> filters_;
    std::vector<std::string> text_fields_;
    std::vector<std::string> score_fields_;
    std::vector<bool> invert_;
    std::string name_;
};

namespace stages {

// Upstream stages/score_filter split stages.
class Score {
public:
    explicit Score(ScoreFilter::Filter filter, const std::string& score_field,
                   const std::string& text_field = "text");
    Score(std::vector<ScoreFilter::Filter> filters, std::vector<std::string> score_fields,
          std::vector<std::string> text_fields = {"text"});
    const std::string& name() const { return name_; }
    DocumentBatch process(DocumentBatch batch) const;

private:
    std::vector<ScoreFilter::Filter> filters_;
    std::vector<std::string> score_fields_;
    std::vector<std::string> text_fields_;
    std::string name_;
};

class Filter {
public:
    explicit Filter(ScoreFilter::Filter filter, const std::string& filter_field, bool invert = false);
    Filter(std::vector<ScoreFilter::Filter> filters, std::vector<std::string> filter_fields,
           std::vector<bool> invert = {false});
    const std::string& name() const { return name_; }
    DocumentBatch process(DocumentBatch batch) const;

private:
    std::vector<ScoreFilter::Filter> filters_;
    std::vector<std::string> filter_fields_;
    std::vector<bool> invert_;
    std::string name_;
};

}  // namespace stages
}  // namespace curator

#endif
