// Executable ProcessingStage wrappers over stages/text/modules.h (include/curator/stages/text/modules_stages.h).

#include "curator/stages/text/modules_stages.h"

#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

#include "curator/stages/config_json.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/stages/text/modifiers/modify_spec.h"

#include <algorithm>

namespace curator {
namespace {

// ProcessingStage.runtime_env(): a Ray-format JSON object the executor forwards to the stage's actors.
std::string stage_runtime_env(const stage_detail::StageConfig& config) {
    const std::string fragment = config.raw("runtime_env");
    if (fragment.empty()) {
        return "";
    }
    if (!detail::fragment_is_object(fragment)) {
        throw std::invalid_argument(config.class_name() +
                                    " config key 'runtime_env' must be an object");
    }
    return fragment;
}

// A string-valued key, or the fallback when the key is absent or null.
std::string optional_string(const stage_detail::StageConfig& config, const std::string& key,
                            const std::string& fallback) {
    const std::string fragment = config.raw(key);
    if (fragment.empty()) {
        return fallback;
    }
    if (!detail::fragment_is_string(fragment)) {
        throw std::invalid_argument(config.class_name() + " config key '" + key +
                                    "' must be a string");
    }
    return decode_json_string(fragment);
}

}  // namespace

void ModuleStage::apply_common_config(const std::string& class_name, const std::string& config_json,
                                      const std::vector<std::string>& known) {
    const stage_detail::StageConfig config(class_name, config_json);
    std::vector<std::string> allowed = known;
    allowed.insert(allowed.end(), {"name", "cpus", "gpus", "gpu_memory_gb", "batch_size",
                                   "num_workers", "num_workers_per_node", "runtime_env"});
    config.reject_unknown(allowed);

    const std::map<std::string, std::string> kwargs = config.with_kwargs();
    if (kwargs.count("name")) {
        set_name(kwargs.at("name"));
    }
    runtime_env_ = stage_runtime_env(config);
    resources_ = Resources(config.number("cpus", 1.0), config.number("gpu_memory_gb", 0.0),
                           config.number("gpus", 0.0));
    if (config.has("batch_size")) {
        has_batch_size_ = true;
        batch_size_ = config.integer("batch_size", 1);
        if (batch_size_ <= 0) {
            throw std::invalid_argument("batch_size must be positive");
        }
    }
    has_num_workers_ = config.has("num_workers");
    num_workers_ = config.integer("num_workers", 0);
    has_num_workers_per_node_ = config.has("num_workers_per_node");
    num_workers_per_node_ = config.number("num_workers_per_node", 0.0);
}

// ---- DocumentSplitter ---------------------------------------------------------------------

DocumentSplitterStage::DocumentSplitterStage(const std::string& config_json)
    : ModuleStage("DocumentSplitter") {
    apply_common_config("DocumentSplitter", config_json,
                        {"separator", "text_field", "segment_id_field"});
    const stage_detail::StageConfig config("DocumentSplitter", config_json);
    splitter_.separator = optional_string(config, "separator", "");
    if (splitter_.separator.empty()) {
        throw std::invalid_argument("empty separator");
    }
    splitter_.text_field = optional_string(config, "text_field", "text");
    splitter_.segment_id_field = optional_string(config, "segment_id_field", "segment_id");
    if (splitter_.text_field.empty() || splitter_.segment_id_field.empty()) {
        throw std::invalid_argument("DocumentSplitter field names must not be empty");
    }
}

DocumentBatch DocumentSplitterStage::process_data(DocumentBatch batch) {
    return splitter_.process(batch, batch.columns);
}

// ---- DocumentJoiner -----------------------------------------------------------------------

DocumentJoinerStage::DocumentJoinerStage(const std::string& config_json)
    : ModuleStage("DocumentJoiner") {
    apply_common_config("DocumentJoiner", config_json,
                        {"separator", "text_field", "segment_id_field", "document_id_field",
                         "drop_segment_id_field", "max_length", "length_field"});
    const stage_detail::StageConfig config("DocumentJoiner", config_json);
    joiner_.separator = optional_string(config, "separator", joiner_.separator);
    joiner_.text_field = optional_string(config, "text_field", joiner_.text_field);
    joiner_.segment_id_field = optional_string(config, "segment_id_field", joiner_.segment_id_field);
    joiner_.document_id_field =
        optional_string(config, "document_id_field", joiner_.document_id_field);
    joiner_.drop_segment_id_field = config.boolean("drop_segment_id_field", true);
    joiner_.has_max_length = config.has("max_length");
    joiner_.max_length = config.integer("max_length", 0);
    joiner_.has_length_field = config.has("length_field");
    joiner_.length_field = optional_string(config, "length_field", "");
    if (joiner_.has_max_length != joiner_.has_length_field) {
        if (joiner_.has_max_length) {
            throw std::invalid_argument("max_length is specified but length_field is not");
        }
        throw std::invalid_argument("length_field is specified but max_length is not");
    }
    if (joiner_.text_field.empty() || joiner_.segment_id_field.empty() ||
        joiner_.document_id_field.empty()) {
        throw std::invalid_argument("DocumentJoiner field names must not be empty");
    }
}

DocumentBatch DocumentJoinerStage::process_data(DocumentBatch batch) {
    return joiner_.process(batch, batch.columns);
}

// ---- AddId --------------------------------------------------------------------------------

// The task id AddId numbers its rows under. Upstream's Task.task_id is the id path the framework
// assigns at each stage boundary: the parent's id plus this task's position ("0" for the EmptyTask
// root, "<parent>_<i>" for a 1-to-1 stage, a content hash for a file group). It is not user-settable,
// and upstream AddId uses it as the uuid part of every id it generates. The Ray path has no task
// objects: a stage gets only the JSONL text of a batch, so no per-batch id reaches process_data.
// Two choices were available:
//   - a per-process counter over the batches a stage has seen: it depends on which actor gets
//     which sub-batch and on retries, so the ids would change from run to run;
//   - the global ordinal of the batch. A barrier stage receives exactly one batch, the whole input,
//     so that ordinal is 0, the same as the root id "0" every upstream task descends from.
// The second is deterministic, so it is used. Consequence: ids are numbered over the whole input
// (0..N-1), where upstream numbers each file group's rows from 0 under its own task id. Ids stay
// unique either way.
constexpr const char* kAddIdRootTaskId = "0";

AddIdStage::AddIdStage(const std::string& config_json) : ModuleStage("add_id") {
    apply_common_config("AddId", config_json, {"id_field", "id_prefix", "overwrite"});
    const stage_detail::StageConfig config("AddId", config_json);
    if (config.raw("id_field").empty()) {
        throw std::invalid_argument("AddId config requires 'id_field'");
    }
    add_id_.id_field = optional_string(config, "id_field", "");
    // Upstream: `f"{prefix}_{uuid}" if self.id_prefix else uuid`, so an empty prefix is no prefix.
    add_id_.id_prefix = optional_string(config, "id_prefix", "");
    add_id_.has_id_prefix = !add_id_.id_prefix.empty();
    add_id_.overwrite = config.boolean("overwrite", false);
}

DocumentBatch AddIdStage::process_data(DocumentBatch batch) {
    // make_ids raises the upstream ValueError when the column exists and overwrite is false.
    const std::vector<std::string> ids =
        add_id_.make_ids(batch.columns, batch.records.size(), kAddIdRootTaskId);
    const bool present = std::find(batch.columns.begin(), batch.columns.end(), add_id_.id_field) !=
                         batch.columns.end();
    if (!present) {
        batch.columns.push_back(add_id_.id_field);
    }
    // Assigning an existing key keeps its position (pandas df[col] = values does the same).
    for (std::size_t row = 0; row < ids.size(); ++row) {
        batch.records[row][add_id_.id_field] = encode_json_string(ids[row]);
    }
    return batch;
}

// ---- JsonlReader --------------------------------------------------------------------------

JsonlReaderStage::JsonlReaderStage(const std::string& config_json)
    : ModuleStage("jsonl_reader") {
    apply_common_config("JsonlReader", config_json, {"fields"});
    const stage_detail::StageConfig config("JsonlReader", config_json);
    if (!config.raw("fields").empty()) {
        has_fields_ = true;
        fields_ = config.string_array("fields");
        if (fields_.empty()) {
            throw std::invalid_argument("JsonlReader config key 'fields' must not be empty");
        }
        for (std::size_t i = 0; i < fields_.size(); ++i) {
            for (std::size_t j = 0; j < i; ++j) {
                if (fields_[i] == fields_[j]) {
                    throw std::invalid_argument("JsonlReader config key 'fields' repeats '" +
                                                fields_[i] + "'");
                }
            }
        }
    }
}

DocumentBatch JsonlReaderStage::process_data(DocumentBatch batch) {
    if (!has_fields_ || batch.records.empty()) {
        return batch;
    }
    // Requested order, existing columns only (pandas_select_columns / pyarrow select keep the request
    // order). A record without a requested column keeps it absent, which renders as null.
    std::vector<std::string> selected;
    for (const std::string& field : fields_) {
        if (std::find(batch.columns.begin(), batch.columns.end(), field) != batch.columns.end()) {
            selected.push_back(field);
        }
    }
    if (selected.empty()) {
        // Upstream's message (pyarrow_direct reader) with the file path, which a batch does not have.
        throw std::invalid_argument("No data read from files");
    }
    for (auto& record : batch.records) {
        DocumentBatch::Record projected;
        for (const std::string& field : selected) {
            const auto it = record.find(field);
            if (it != record.end()) {
                projected[field] = it->second;
            }
        }
        record = std::move(projected);
    }
    batch.columns = std::move(selected);
    return batch;
}

// ---- Modify -------------------------------------------------------------------------------

namespace {

// A key counts as given when it is present and not null, the way a CLI option is either passed or not.
bool key_given(const stage_detail::StageConfig& config, const std::string& key) {
    return !config.raw(key).empty();
}

// One entry of "modifiers": the CLI's --modifier group, option for option.
ModifySpec modify_spec_from_config(const std::string& fragment) {
    const stage_detail::StageConfig entry("Modify modifier", fragment);
    entry.reject_unknown({"name", "pattern", "label", "left_index", "right_index", "left_text",
                          "right_text", "include_left", "include_right", "strip"});
    ModifySpec spec;
    spec.name = optional_string(entry, "name", "");
    if (spec.name.empty()) {
        throw std::invalid_argument("Modify modifier config requires a non-empty 'name'");
    }
    spec.patterns = entry.string_array("pattern");
    if (key_given(entry, "label")) {
        spec.label = optional_string(entry, "label", "");
        spec.label_set = true;
    }
    if (key_given(entry, "left_index")) {
        spec.left_index = true;
        spec.left_value = entry.integer("left_index", 0);
        spec.slicer_option = true;
    }
    if (key_given(entry, "right_index")) {
        spec.right_index = true;
        spec.right_value = entry.integer("right_index", 0);
        spec.slicer_option = true;
    }
    if (key_given(entry, "left_text")) {
        spec.left_text = true;
        spec.left_string = optional_string(entry, "left_text", "");
        spec.slicer_option = true;
    }
    if (key_given(entry, "right_text")) {
        spec.right_text = true;
        spec.right_string = optional_string(entry, "right_text", "");
        spec.slicer_option = true;
    }
    if (key_given(entry, "include_left")) {
        spec.include_left = entry.boolean("include_left", true);
        spec.slicer_option = true;
    }
    if (key_given(entry, "include_right")) {
        spec.include_right = entry.boolean("include_right", true);
        spec.slicer_option = true;
    }
    if (key_given(entry, "strip")) {
        spec.strip = entry.boolean("strip", true);
        spec.slicer_option = true;
    }
    return spec;
}

}  // namespace

ModifyStage::ModifyStage(const std::string& config_json) : ModuleStage("Modify") {
    apply_common_config("Modify", config_json, {"modifiers", "text_field", "result_field"});
    const stage_detail::StageConfig config("Modify", config_json);
    const std::vector<std::string> entries = config.array("modifiers");
    if (entries.empty()) {
        throw std::invalid_argument("Modify config requires a non-empty 'modifiers' list");
    }
    for (const std::string& entry : entries) {
        if (!detail::fragment_is_object(entry)) {
            throw std::invalid_argument("Modify 'modifiers' entries must be objects");
        }
        modifiers_.push_back(make_modifier(modify_spec_from_config(entry)));
    }
    text_field_ = optional_string(config, "text_field", "text");
    if (text_field_.empty()) {
        throw std::invalid_argument("--text-field must not be empty");
    }
    // modify_main: a result field equal to the input field means "update in place".
    target_ = optional_string(config, "result_field", "");
    if (target_.empty() || target_ == text_field_) {
        target_ = text_field_;
    }
}

DocumentBatch ModifyStage::process_data(DocumentBatch batch) {
    // modify_main: the first modifier reads text_field, then the chain reads the result field.
    std::string input = text_field_;
    for (const auto& modifier : modifiers_) {
        batch = modifier->modify_batch(std::move(batch), input, target_);
        input = target_;
    }
    return batch;
}

}  // namespace curator
