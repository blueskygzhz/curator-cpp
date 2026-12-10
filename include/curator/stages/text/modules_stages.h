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

// modules/add_id.py AddId. Config:
//   {"id_field": "uid", "id_prefix": "run" | null, "overwrite": false}
// Barrier stage: the executor hands it the whole input in one call, and the ids are numbered over
// that input (row 0 is the first record of the input). Upstream numbers each task's rows from 0
// under the task's own id; the Ray path has no per-batch task id, so the one batch a barrier
// receives carries the root task id "0" (see the .cc for the full reasoning). Ids are
// "<id_prefix>_0_<row>" with a prefix, "0_<row>" without one; an empty id_prefix counts as no prefix,
// like upstream's truthiness test.
class AddIdStage : public ModuleStage {
public:
    explicit AddIdStage(const std::string& config_json);

    std::string class_name() const override { return "AddId"; }
    bool is_barrier() const override { return true; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    AddId add_id_;
};

// stages/text/io/reader/jsonl.py JsonlReaderStage, the part of JsonlReader that runs per batch. Config:
//   {"fields": ["id", "text"] | null}
// The driver has already read the input files (one partition per file group, see
// ray_driver_main.cc), so the stage receives the records and keeps the requested columns in request
// order, like pandas_select_columns / pyarrow select. It does not open files and does not take
// read_kwargs or the ID-generator options. Barrier stage: the whole input is one batch, so the check
// "none of the requested columns exists" is made once over the input (upstream makes it per file).
class JsonlReaderStage : public ModuleStage {
public:
    explicit JsonlReaderStage(const std::string& config_json);

    std::string class_name() const override { return "JsonlReader"; }
    bool is_barrier() const override { return true; }
    DocumentBatch process_data(DocumentBatch batch) override;

private:
    bool has_fields_ = false;
    std::vector<std::string> fields_;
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
