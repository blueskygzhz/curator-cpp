#ifndef CURATOR_STAGES_TEXT_MODULES_STAGES_H
#define CURATOR_STAGES_TEXT_MODULES_STAGES_H

// Executable ProcessingStage wrappers over the pandas-stage ports in stages/text/modules.h. They are
// registered by their upstream class names (stages/registry.h) so the Ray executor can rebuild them on
// a worker from a class name plus a JSON config object.

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "curator/stages/base.h"
#include "curator/stages/text/modifiers/doc_modifier.h"
#include "curator/stages/text/modules.h"

namespace curator {

// Shared ProcessingStage surface of the stages in this file. Every config object may carry the
// with_() keys ("name", "cpus", "gpus", "gpu_memory_gb", "batch_size"), the worker sizing keys
// ("num_workers", "num_workers_per_node") and "runtime_env", like the stages in builtin_stages.h.
class ModuleStage : public ProcessingStage {
public:
    Resources resources() const override { return resources_; }
    std::string runtime_env() const override { return runtime_env_; }
    bool has_batch_size() const override { return has_batch_size_; }
    long long batch_size() const override { return batch_size_; }
    bool has_num_workers() const override { return has_num_workers_; }
    long long num_workers() const override { return num_workers_; }
    bool has_num_workers_per_node() const override { return has_num_workers_per_node_; }
    double num_workers_per_node() const override { return num_workers_per_node_; }

protected:
    explicit ModuleStage(std::string name) : ProcessingStage(std::move(name)) {}
    // Rejects keys outside `known` plus the common keys above, then applies the common keys.
    void apply_common_config(const std::string& class_name, const std::string& config_json,
                             const std::vector<std::string>& known);

private:
    Resources resources_;
    std::string runtime_env_;
    bool has_batch_size_ = false;
    long long batch_size_ = 0;
    bool has_num_workers_ = false;
    long long num_workers_ = 0;
    bool has_num_workers_per_node_ = false;
    double num_workers_per_node_ = 0.0;
};

// modules/splitter.py DocumentSplitter. Config:
//   {"separator": "\n\n", "text_field": "text", "segment_id_field": "segment_id"}
// Per-row: each input row yields one row per separator-delimited segment.
class DocumentSplitterStage : public ModuleStage {
public:
    explicit DocumentSplitterStage(const std::string& config_json);

    std::string class_name() const override { return "DocumentSplitter"; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    DocumentSplitter splitter_;
};

// modules/joiner.py DocumentJoiner. Config:
//   {"separator": "\n\n", "text_field": "text", "segment_id_field": "segment_id",
//    "document_id_field": "id", "drop_segment_id_field": true, "max_length": N, "length_field": "f"}
// max_length and length_field must be given together. Grouping by document id needs every row, so
// this stage is a barrier.
class DocumentJoinerStage : public ModuleStage {
public:
    explicit DocumentJoinerStage(const std::string& config_json);

    std::string class_name() const override { return "DocumentJoiner"; }
    bool is_barrier() const override { return true; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    DocumentJoiner joiner_;
};

// The Modify stage (CLI `modify`): applies a chain of modifiers in order. Config:
//   {"modifiers": [{"name": "line-remover", "pattern": ["..."]}, {"name": "slicer",
//    "left_index": 0, "right_text": "...", "include_left": true, "include_right": false,
//    "strip": true}, {"name": "fasttext-label", "label": "..."}, ...],
//    "text_field": "text", "result_field": "text"}
// Each modifier entry takes the CLI's --modifier options: "pattern" (list of strings), "label",
// "left_index"/"right_index" (integers), "left_text"/"right_text" (strings), "include_left",
// "include_right" and "strip" (booleans, slicer only). Presence of a slicer key on a non-slicer
// modifier is rejected, like the CLI. As in modify_main, the first modifier reads text_field and every
// modifier writes result_field (default: text_field in place).
class ModifyStage : public ModuleStage {
public:
    explicit ModifyStage(const std::string& config_json);

    std::string class_name() const override { return "Modify"; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    std::vector<std::shared_ptr<DocumentModifier>> modifiers_;
    std::string text_field_;
    std::string target_;
};

}  // namespace curator

#endif
