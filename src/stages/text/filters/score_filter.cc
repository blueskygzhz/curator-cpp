// Ports of upstream filters/score_filter.py (Score, ScoreFilter, and the split Score/Filter
// stages) plus filters/doc_filter.py plumbing.

#include "curator/stages/text/filters/score_filter.h"

#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/filters/doc_filter.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace curator {
namespace {

template <typename T>
void broadcast(std::vector<T>& values, std::size_t count, const char* field) {
    if (values.size() == 1 && count > 1) {
        const T value = values.front();
        values.resize(count, value);
    }
    if (values.size() != count) {
        throw std::invalid_argument(std::string(field) + " count must match filter count");
    }
}

bool has_column(const DocumentBatch& batch, const std::string& key) {
    return std::find(batch.columns.begin(), batch.columns.end(), key) != batch.columns.end();
}

std::string stage_name(const std::vector<ScoreFilter::Filter>& filters, const std::string& prefix) {
    if (filters.empty()) {
        throw std::invalid_argument("at least one document filter is required");
    }
    std::string name = filters.size() == 1 ? "" : prefix + "_chain_of";
    for (const auto& filter : filters) {
        if (!filter) {
            throw std::invalid_argument("document filter must not be null");
        }
        if (!name.empty()) {
            name += '_';
        }
        name += filter->name();
    }
    return name;
}

std::vector<Score> score_column(const DocumentBatch& batch, const std::string& key,
                                const DocumentFilter& filter) {
    if (!has_column(batch, key)) {
        throw std::invalid_argument("missing text column: " + key);
    }
    std::vector<Score> scores;
    scores.reserve(batch.records.size());
    for (const auto& record : batch.records) {
        const auto field = record.find(key);
        const auto start = field == record.end() ? std::string::npos : field->second.find_first_not_of(" \t\r");
        if (start == std::string::npos || field->second[start] != '"') {
            throw std::invalid_argument("text column must contain strings: " + key);
        }
        scores.push_back(filter.score_document(decode_json_string(field->second)));
    }
    return scores;
}

void write_scores(DocumentBatch& batch, const std::string& key, const std::vector<Score>& scores) {
    if (!has_column(batch, key)) {
        batch.columns.push_back(key);
    }
    for (std::size_t row = 0; row < scores.size(); ++row) {
        batch.records[row][key] = scores[row].to_json();
    }
}

void apply_mask(DocumentBatch& batch, const std::vector<bool>& mask) {
    if (mask.empty()) {
        // An empty object-typed pandas mask is treated as a column selector.
        batch.columns.clear();
    }
    std::size_t kept = 0;
    for (std::size_t row = 0; row < mask.size(); ++row) {
        if (mask[row]) {
            if (row != kept) {
                batch.records[kept] = std::move(batch.records[row]);
            }
            ++kept;
        }
    }
    batch.records.resize(kept);
}

template <typename T>
Score parse_number(const std::string& json, const std::string& key) {
    std::istringstream input(json);
    input.imbue(std::locale::classic());
    T number;
    if (!(input >> number) || !std::isfinite(static_cast<long double>(number))) {
        throw std::invalid_argument("filter column must contain finite scores: " + key);
    }
    if (!(input >> std::ws).eof()) {
        throw std::invalid_argument("filter column must contain finite scores: " + key);
    }
    return Score(number);
}

Score read_score(const DocumentBatch::Record& record, const std::string& key) {
    const auto field = record.find(key);
    if (field == record.end()) {
        throw std::invalid_argument("filter column must contain finite scores: " + key);
    }
    const auto& json = field->second;
    // A null score is a missing value: upstream's pandas column is float64 with NaN there, and the
    // keep_document comparisons on NaN are false (so the row is dropped, or kept when inverted).
    if (json == "null") {
        return Score(std::numeric_limits<double>::quiet_NaN());
    }
    return json.find_first_of(".eE") == std::string::npos ? parse_number<std::int64_t>(json, key)
                                                         : parse_number<double>(json, key);
}

}  // namespace

long double Score::value() const {
    return integral_ ? static_cast<long double>(integer_) : static_cast<long double>(real_);
}

std::string Score::to_json() const {
    if (integral_) {
        return std::to_string(integer_);
    }
    if (!std::isfinite(real_)) {
        return "null";
    }
    // The score column is float64 upstream, so the fragment uses the pandas to_json
    // double spelling (pandas_json_double).
    return detail::pandas_json_double(real_);
}

ScoreFilter::ScoreFilter(Filter filter, const std::string& text_field)
    : ScoreFilter(std::vector<Filter>{std::move(filter)}, {text_field}) {}

ScoreFilter::ScoreFilter(Filter filter, const std::string& text_field, const std::string& score_field,
                         bool invert)
    : ScoreFilter(std::vector<Filter>{std::move(filter)}, {text_field}, {score_field}, {invert}) {}

ScoreFilter::ScoreFilter(std::vector<Filter> filters, std::vector<std::string> text_fields,
                         std::vector<std::string> score_fields, std::vector<bool> invert)
    : filters_(std::move(filters)), text_fields_(std::move(text_fields)),
      score_fields_(std::move(score_fields)), invert_(std::move(invert)) {
    name_ = stage_name(filters_, "score_filter");
    broadcast(text_fields_, filters_.size(), "text_field");
    broadcast(invert_, filters_.size(), "invert");
    if (!score_fields_.empty() && score_fields_.size() != filters_.size()) {
        throw std::invalid_argument("score_field count must match filter count");
    }
}

DocumentBatch ScoreFilter::process(DocumentBatch batch) const {
    if (batch.records.empty() || batch.columns.empty()) {
        return batch;
    }
    for (std::size_t i = 0; i < filters_.size(); ++i) {
        const auto scores = score_column(batch, text_fields_[i], *filters_[i]);
        if (!score_fields_.empty()) {
            write_scores(batch, score_fields_[i], scores);
        }
        std::vector<bool> mask;
        mask.reserve(scores.size());
        for (const auto& score : scores) {
            mask.push_back(filters_[i]->keep_document(score) != invert_[i]);
        }
        apply_mask(batch, mask);
    }
    return batch;
}

namespace stages {

Score::Score(ScoreFilter::Filter filter, const std::string& score_field, const std::string& text_field)
    : Score(std::vector<ScoreFilter::Filter>{std::move(filter)}, {score_field}, {text_field}) {}

Score::Score(std::vector<ScoreFilter::Filter> filters, std::vector<std::string> score_fields,
             std::vector<std::string> text_fields)
    : filters_(std::move(filters)), score_fields_(std::move(score_fields)),
      text_fields_(std::move(text_fields)), name_(stage_name(filters_, "score")) {
    broadcast(text_fields_, filters_.size(), "text_field");
    if (score_fields_.size() != filters_.size()) {
        throw std::invalid_argument("score_field count must match filter count");
    }
}

DocumentBatch Score::process(DocumentBatch batch) const {
    if (batch.records.empty() || batch.columns.empty()) {
        return batch;
    }
    for (std::size_t i = 0; i < filters_.size(); ++i) {
        const auto scores = score_column(batch, text_fields_[i], *filters_[i]);
        write_scores(batch, score_fields_[i], scores);
    }
    return batch;
}

Filter::Filter(ScoreFilter::Filter filter, const std::string& filter_field, bool invert)
    : Filter(std::vector<ScoreFilter::Filter>{std::move(filter)}, {filter_field}, {invert}) {}

Filter::Filter(std::vector<ScoreFilter::Filter> filters, std::vector<std::string> filter_fields,
               std::vector<bool> invert)
    : filters_(std::move(filters)), filter_fields_(std::move(filter_fields)), invert_(std::move(invert)),
      name_(stage_name(filters_, "filter")) {
    if (filter_fields_.size() != filters_.size()) {
        throw std::invalid_argument("filter_field count must match filter count");
    }
    broadcast(invert_, filters_.size(), "invert");
}

DocumentBatch Filter::process(DocumentBatch batch) const {
    if (batch.records.empty() || batch.columns.empty()) {
        return batch;
    }
    for (std::size_t i = 0; i < filters_.size(); ++i) {
        const auto& key = filter_fields_[i];
        if (!has_column(batch, key)) {
            throw std::invalid_argument("missing filter column: " + key);
        }
        std::vector<bool> mask;
        mask.reserve(batch.records.size());
        for (const auto& record : batch.records) {
            mask.push_back(filters_[i]->keep_document(read_score(record, key)) != invert_[i]);
        }
        apply_mask(batch, mask);
    }
    return batch;
}

}  // namespace stages
}  // namespace curator
