#ifndef CURATOR_STAGES_BUILTIN_STAGES_H
#define CURATOR_STAGES_BUILTIN_STAGES_H

#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "curator/stages/base.h"
#include "curator/stages/text/filters/score_filter.h"

namespace curator {

// Executable ProcessingStage wrappers over the ported processing logic. These are the stages the
// Ray/Xenna executors can ship to workers by name (stages/registry.h); each one owns exactly the
// batch-processing behaviour of its non-stage counterpart, so a pipeline built from them produces
// the same bytes as the CLI running that logic in-process.
//
// Every config object may also carry the ProcessingStage.with_() keys: "name", "cpus", "gpus",
// "gpu_memory_gb" and "batch_size". They are validated by the base class, and "batch_size" doubles
// as the stage's own worker batch size. "runtime_env" (a Ray-format object) is the stage's
// ProcessingStage.runtime_env(), which the executors forward to that stage's actors.

// Upstream stages/score_filter ScoreFilter: scores the text field(s) and keeps the documents that
// pass every filter. Config (JSON object):
//   {"preset": "english"}  OR  {"filters": [<DocumentFilterOptions>, ...]}
// plus "text_fields": [...], "score_fields": [...], "invert": [...] and worker sizing
// "num_workers"/"num_workers_per_node".
// A DocumentFilterOptions is one entry of the CLI's --filter group:
//   {"filter": "word-count", "min": "50", "max": "100000", "lang": "en", "score_field": "wc",
//    "invert": false, "ngram_size": "2", "prefix_length": "100", ...}
class ScoreFilterStage : public ProcessingStage {
public:
    explicit ScoreFilterStage(const std::string& config_json);
    ~ScoreFilterStage() override;

    std::string class_name() const override { return "ScoreFilter"; }
    Resources resources() const override { return resources_; }
    std::string runtime_env() const override { return runtime_env_; }
    bool has_batch_size() const override { return has_batch_size_; }
    long long batch_size() const override { return batch_size_; }
    bool has_num_workers() const override { return has_num_workers_; }
    long long num_workers() const override { return num_workers_; }
    bool has_num_workers_per_node() const override { return has_num_workers_per_node_; }
    double num_workers_per_node() const override { return num_workers_per_node_; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
    Resources resources_;
    std::string runtime_env_;
    bool has_batch_size_ = false;
    long long batch_size_ = 0;
    bool has_num_workers_ = false;
    long long num_workers_ = 0;
    bool has_num_workers_per_node_ = false;
    double num_workers_per_node_ = 0.0;
};

// Upstream stages/score_filter Filter: keeps the documents whose existing score column passes the
// filter(s), without computing a score from the text. Config (JSON object):
//   {"filter_fn": <DocumentFilterOptions> | [<DocumentFilterOptions>, ...],
//    "filter_field": "wc" | ["wc", "mean"], "invert": false | [true, false], "verbose": false,
//    "lang": "en", "name": ...}
// plus the with_() keys and worker sizing. A DocumentFilterOptions entry is the ScoreFilter one, except
// that "score_field", "invert" and "lang" are rejected: the score column is "filter_field", inversion is
// the top-level "invert" and the language is the top-level "lang". The filters run in order on the
// same batch, through the split stages::Filter of stages/text/filters/score_filter.h (the ScoreFilter
// module's Filter), so a chain matches ScoreFilter's per-filter application.
class FilterStage : public ProcessingStage {
public:
    explicit FilterStage(const std::string& config_json);

    std::string class_name() const override { return "Filter"; }
    Resources resources() const override { return resources_; }
    std::string runtime_env() const override { return runtime_env_; }
    bool has_batch_size() const override { return has_batch_size_; }
    long long batch_size() const override { return batch_size_; }
    bool has_num_workers() const override { return has_num_workers_; }
    long long num_workers() const override { return num_workers_; }
    bool has_num_workers_per_node() const override { return has_num_workers_per_node_; }
    double num_workers_per_node() const override { return num_workers_per_node_; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    std::unique_ptr<stages::Filter> filter_;
    std::vector<std::string> filter_fields_;
    Resources resources_;
    std::string runtime_env_;
    bool has_batch_size_ = false;
    long long batch_size_ = 0;
    bool has_num_workers_ = false;
    long long num_workers_ = 0;
    bool has_num_workers_per_node_ = false;
    double num_workers_per_node_ = 0.0;
};

// Upstream stages/text TextLengthFilter: keeps documents whose text length (Unicode code points)
// is within [min_length, max_length] (inclusive; absent bounds are unbounded). Config:
// {"min_length": N, "max_length": N, "text_field": "text"} plus the with_() keys.
class TextLengthFilterStage : public ProcessingStage {
public:
    explicit TextLengthFilterStage(const std::string& config_json);

    std::string class_name() const override { return "TextLengthFilter"; }
    bool has_batch_size() const override { return false; }
    Resources resources() const override { return resources_; }
    std::string runtime_env() const override { return runtime_env_; }
    bool has_num_workers() const override { return has_num_workers_; }
    long long num_workers() const override { return num_workers_; }
    bool has_num_workers_per_node() const override { return has_num_workers_per_node_; }
    double num_workers_per_node() const override { return num_workers_per_node_; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    bool has_min_length_ = false;
    long long min_length_ = 0;
    bool has_max_length_ = false;
    long long max_length_ = 0;
    std::string text_field_;
    Resources resources_;
    std::string runtime_env_;
    bool has_num_workers_ = false;
    long long num_workers_ = 0;
    bool has_num_workers_per_node_ = false;
    double num_workers_per_node_ = 0.0;
};

// Exact-text deduplication over one whole input. Config: {"text_field": "text",
// "normalize_text": false, "batch_size": N?}. Deduplication needs every record at once, so this
// stage is a barrier (is_barrier): the executor merges the whole input and calls process_data once
// on it, which runs exact_dedup_whole_input.
class ExactDedupStage : public ProcessingStage {
public:
    explicit ExactDedupStage(const std::string& config_json);

    std::string class_name() const override { return "ExactDuplicates"; }
    bool is_barrier() const override { return true; }
    bool has_batch_size() const override { return true; }
    long long batch_size() const override { return batch_size_; }
    Resources resources() const override { return resources_; }
    std::string runtime_env() const override { return runtime_env_; }
    bool has_num_workers() const override { return has_num_workers_; }
    long long num_workers() const override { return num_workers_; }
    bool has_num_workers_per_node() const override { return has_num_workers_per_node_; }
    double num_workers_per_node() const override { return num_workers_per_node_; }
    const std::string& text_field() const { return text_field_; }
    bool normalize_text() const { return normalize_text_; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    std::string text_field_;
    bool normalize_text_ = false;
    Resources resources_;
    std::string runtime_env_;
    long long batch_size_ = 1;
    bool has_num_workers_ = false;
    long long num_workers_ = 0;
    bool has_num_workers_per_node_ = false;
    double num_workers_per_node_ = 0.0;
};

}  // namespace curator

#endif
