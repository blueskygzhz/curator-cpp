// Executable ProcessingStage wrappers (include/curator/stages/builtin_stages.h): the stages the
// Ray/Xenna executors rebuild on a worker from a class name plus a JSON config object.

#include "curator/stages/builtin_stages.h"

#include "curator/python_semantics.h"
#include "curator/stages/config_json.h"
#include "curator/stages/deduplication/exact_dedup.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/filters/factory.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

namespace curator {
namespace {

// ProcessingStage.runtime_env(): a Ray-format JSON object the executor forwards to the stage's
// actors (upstream XennaStageAdapter.env_info). Read straight from the config object; empty when
// the stage does not set one.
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

// The CLI's --filter group as it appears in a stage config.
DocumentFilterOptions document_filter_options(const std::string& fragment) {
    stage_detail::StageConfig entry("ScoreFilter filter", fragment);
    entry.reject_unknown({"filter", "min", "max", "score_field", "ngram_size", "prefix_length",
                          "extension", "no_extension", "metadata_file", "substring", "position",
                          "threshold", "cache_dir", "threshold_char", "invert", "count_all", "lang"});
    DocumentFilterOptions options;
    options.name = entry.text("filter");
    options.minimum = entry.text("min");
    options.maximum = entry.text("max");
    options.score_field = entry.text("score_field");
    options.ngram_size = entry.text("ngram_size");
    options.prefix_length = entry.text("prefix_length");
    options.extension = entry.text("extension");
    options.metadata_file = entry.text("metadata_file");
    options.substring = entry.text("substring");
    options.position = entry.text("position");
    options.threshold = entry.text("threshold");
    options.cache_dir = entry.text("cache_dir");
    options.threshold_char = entry.text("threshold_char");
    options.invert = entry.boolean("invert");
    options.count_all = entry.boolean("count_all");
    options.extension_set = entry.has("extension");
    options.extension_none = entry.boolean("no_extension");
    options.substring_set = entry.has("substring");
    return options;
}

// Record field as a decoded string; absent values are empty, like a missing DataFrame cell.
std::string text_value(const DocumentBatch::Record& record, const std::string& field) {
    const auto it = record.find(field);
    if (it == record.end() || detail::fragment_is_null(it->second)) {
        return "";
    }
    return detail::fragment_is_string(it->second) ? decode_json_string(it->second) : it->second;
}

std::size_t code_point_count(const std::string& text) {
    std::size_t count = 0;
    for (std::size_t i = 0; i < text.size(); ++count) {
        next_utf8_code_point(text, i);
    }
    return count;
}

}  // namespace

// ---- ScoreFilter --------------------------------------------------------------------------

struct ScoreFilterStage::Impl {
    // One filter per entry, applied in order to the same batch. This is what upstream's
    // ScoreFilter.process does (df = df[bool_mask] in a loop on the same frame) and what the CLI's
    // --preset path does; folding the filters into one ScoreFilter would wipe every column whenever
    // a score field is absent (apply_mask treats an empty object mask as a column selector).
    std::vector<std::unique_ptr<ScoreFilter>> filters;
};

ScoreFilterStage::ScoreFilterStage(const std::string& config_json)
    : ProcessingStage("ScoreFilter") {
    const stage_detail::StageConfig config("ScoreFilter", config_json);
    config.reject_unknown({"filters", "preset", "text_fields", "score_fields", "invert", "lang",
                           "name", "cpus", "gpus", "gpu_memory_gb", "is_spmd", "batch_size", "num_workers",
                           "num_workers_per_node", "runtime_env"});

    // with_() keys first: they own the name and the resource/sizing knobs.
    const std::map<std::string, std::string> kwargs = config.with_kwargs();
    if (kwargs.count("name")) {
        set_name(kwargs.at("name"));
    }
    runtime_env_ = stage_runtime_env(config);
    resources_ = resources_from_config(config);
    if (config.has("batch_size")) {
        has_batch_size_ = true;
        batch_size_ = config.integer("batch_size", 1);
    }
    has_num_workers_ = config.has("num_workers");
    num_workers_ = config.integer("num_workers", 0);
    has_num_workers_per_node_ = config.has("num_workers_per_node");
    num_workers_per_node_ = config.number("num_workers_per_node", 0.0);

    const std::string preset = config.text("preset");
    const std::vector<std::string> filter_specs = config.array("filters");
    if (preset.empty() == filter_specs.empty()) {
        throw std::invalid_argument(
            "ScoreFilter config requires exactly one of 'filters' and 'preset'");
    }
    const std::vector<std::string> text_fields = config.string_array("text_fields");
    const std::vector<std::string> score_fields = config.string_array("score_fields");
    std::vector<bool> invert = config.boolean_array("invert");
    const std::string lang = config.text("lang").empty() ? "en" : config.text("lang");

    std::vector<ScoreFilter::Filter> filters;
    // Effective per-filter fields: the CLI puts --score-field / --invert / --text-field in the
    // --filter group, so the top-level lists only override what the entries do not set.
    std::vector<std::string> filter_score_fields;
    std::vector<bool> filter_inverts;
    if (!preset.empty()) {
        // CLI --preset english: the heuristic chain, no per-filter score/invert settings, lang "en".
        if (preset != "english") {
            throw std::invalid_argument("unknown preset: " + preset);
        }
        if (!score_fields.empty() || !invert.empty() || lang != "en") {
            throw std::invalid_argument(
                "preset cannot be combined with score_fields, invert or lang");
        }
        filters = english_heuristic_filters();
        filter_inverts.assign(filters.size(), false);
    } else {
        if (!text_fields.empty() && text_fields.size() != filter_specs.size() &&
            text_fields.size() != 1) {
            throw std::invalid_argument("text_fields count must match filter count");
        }
        if (!invert.empty() && invert.size() != filter_specs.size() && invert.size() != 1) {
            throw std::invalid_argument("invert count must match filter count");
        }
        if (!score_fields.empty() && score_fields.size() != filter_specs.size()) {
            throw std::invalid_argument("score_fields count must match filter count");
        }
        filters.reserve(filter_specs.size());
        filter_score_fields.reserve(filter_specs.size());
        filter_inverts.reserve(filter_specs.size());
        for (std::size_t i = 0; i < filter_specs.size(); ++i) {
            const DocumentFilterOptions entry = document_filter_options(filter_specs[i]);
            filters.push_back(make_document_filter(entry, lang));
            filter_score_fields.push_back(score_fields.empty() ? entry.score_field : score_fields[i]);
            filter_inverts.push_back(invert.empty() ? entry.invert
                                                    : (invert.size() == 1 ? invert.front() : invert[i]));
        }
    }

    // Upstream's single ScoreFilter over the whole chain names it after every filter; keep that name
    // (the executors and stage-perf records key on it) while still running the filters one at a time.
    if (kwargs.count("name") == 0) {
        const ScoreFilter chain_name(filters,
                                     text_fields.empty() ? std::vector<std::string>{"text"} : text_fields,
                                     filter_score_fields, filter_inverts);
        set_name(chain_name.name());
    }

    impl_.reset(new Impl());
    impl_->filters.reserve(filters.size());
    for (std::size_t i = 0; i < filters.size(); ++i) {
        const std::string& text_field = text_fields.empty() ? std::string("text")
                                     : (text_fields.size() == 1 ? text_fields.front() : text_fields[i]);
        const bool flipped = i < filter_inverts.size() ? filter_inverts[i] : false;
        // No score field must stay "not given": passing an empty score_field name to the
        // single-filter constructor would append an empty column to the batch.
        const std::string& score_field = i < filter_score_fields.size() ? filter_score_fields[i]
                                                                        : std::string();
        impl_->filters.push_back(std::unique_ptr<ScoreFilter>(new ScoreFilter(
            std::vector<ScoreFilter::Filter>{filters[i]},
            std::vector<std::string>{text_field},
            score_field.empty() ? std::vector<std::string>() : std::vector<std::string>{score_field},
            std::vector<bool>{flipped})));
    }
}

ScoreFilterStage::~ScoreFilterStage() = default;

DocumentBatch ScoreFilterStage::process_data(DocumentBatch batch) {
    for (const auto& filter : impl_->filters) {
        if (batch.records.empty()) {
            break;
        }
        batch = filter->process(std::move(batch));
    }
    return batch;
}

// ---- Filter -------------------------------------------------------------------------------

namespace {

// One "filter_fn" entry: a ScoreFilter filter entry. score_field, invert and lang belong to the Filter
// stage itself (the score column is filter_field, inversion and language are top-level keys), so an
// entry that sets them is rejected rather than silently ignored.
DocumentFilterOptions filter_fn_options(const std::string& fragment) {
    const stage_detail::StageConfig entry("Filter filter_fn", fragment);
    for (const char* key : {"score_field", "invert", "lang"}) {
        if (!entry.raw(key).empty()) {
            throw std::invalid_argument(std::string("Filter filter_fn entries take no '") + key +
                                        "' key: use filter_field, the top-level invert and lang");
        }
    }
    return document_filter_options(fragment);
}

}  // namespace

FilterStage::FilterStage(const std::string& config_json) : ProcessingStage("filter") {
    const stage_detail::StageConfig config("Filter", config_json);
    config.reject_unknown({"filter_fn", "filter_field", "invert", "verbose", "lang", "name", "cpus",
                           "gpus", "gpu_memory_gb", "is_spmd", "batch_size", "num_workers",
                           "num_workers_per_node", "runtime_env"});
    const std::map<std::string, std::string> kwargs = config.with_kwargs();
    if (kwargs.count("name")) {
        set_name(kwargs.at("name"));
    }
    runtime_env_ = stage_runtime_env(config);
    resources_ = resources_from_config(config);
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

    // filter_fn: one filter entry, or a list of them (upstream: a DocumentFilter or list[DocumentFilter]).
    const std::string fn_fragment = config.raw("filter_fn");
    if (fn_fragment.empty()) {
        throw std::invalid_argument("Filter config requires 'filter_fn'");
    }
    const bool multiple = detail::fragment_is_array(fn_fragment);
    if (!multiple && !detail::fragment_is_object(fn_fragment)) {
        throw std::invalid_argument("Filter config key 'filter_fn' must be an object or an array of objects");
    }
    const std::vector<std::string> entries =
        multiple ? config.array("filter_fn") : std::vector<std::string>(1, fn_fragment);
    if (entries.empty()) {
        throw std::invalid_argument("Filter config key 'filter_fn' must not be empty");
    }
    const std::string lang = config.text("lang").empty() ? "en" : config.text("lang");
    std::vector<ScoreFilter::Filter> filters;
    filters.reserve(entries.size());
    for (const std::string& entry : entries) {
        filters.push_back(make_document_filter(filter_fn_options(entry), lang));
    }
    const std::size_t count = filters.size();

    // filter_field: the column each filter reads. Normalized as upstream _validate_and_normalize_filters
    // does: a single filter takes one field; a list of filters takes a list with one field per filter
    // (a one-element list or a string is rejected for a list of filters, as upstream does).
    const std::string field_fragment = config.raw("filter_field");
    if (field_fragment.empty()) {
        throw std::invalid_argument("Filter config requires 'filter_field'");
    }
    const bool field_is_list = detail::fragment_is_array(field_fragment);
    if (!field_is_list && !detail::fragment_is_string(field_fragment)) {
        throw std::invalid_argument("Filter config key 'filter_field' must be a string or an array of strings");
    }
    const std::vector<std::string> fields =
        field_is_list ? config.string_array("filter_field")
                      : std::vector<std::string>(1, config.text("filter_field"));
    if (multiple) {
        if (!field_is_list || fields.size() == 1) {
            throw std::invalid_argument("filter_field must be a list of strings if multiple filters are used");
        }
        if (fields.size() != count) {
            throw std::invalid_argument("Number of filter_field fields must match number of functions");
        }
    } else {
        if (fields.empty()) {
            throw std::invalid_argument("filter_field must not be empty");
        }
        if (fields.size() > 1) {
            throw std::invalid_argument("More filter_field fields than functions provided");
        }
    }

    // invert: one flag for every filter, or a list of them; a single flag applies to all filters.
    std::vector<bool> invert;
    if (detail::fragment_is_array(config.raw("invert"))) {
        invert = config.boolean_array("invert");
        if (invert.empty()) {
            throw std::invalid_argument("invert must not be empty");
        }
        if (!multiple && invert.size() > 1) {
            throw std::invalid_argument("More invert fields than functions provided");
        }
        if (multiple && invert.size() != 1 && invert.size() != count) {
            throw std::invalid_argument("Number of invert fields must match number of functions");
        }
    } else {
        invert.push_back(config.boolean("invert", false));
    }
    // verbose only controls upstream logging; it is validated and has no effect on the output.
    config.boolean("verbose", false);

    filter_fields_ = fields;
    filter_.reset(new stages::Filter(filters, fields, invert));
    if (kwargs.count("name") == 0) {
        set_name(filter_->name());
    }
}

DocumentBatch FilterStage::process_data(DocumentBatch batch) {
    // A missing filter column is a KeyError upstream, and str(KeyError(field)) is the quoted field name.
    // stages::Filter reports the same condition with its own message, so the stage checks first.
    if (!batch.records.empty() && !batch.columns.empty()) {
        for (const std::string& field : filter_fields_) {
            if (std::find(batch.columns.begin(), batch.columns.end(), field) == batch.columns.end()) {
                throw std::invalid_argument("'" + field + "'");
            }
        }
    }
    return filter_->process(std::move(batch));
}

// ---- TextLengthFilter ---------------------------------------------------------------------

TextLengthFilterStage::TextLengthFilterStage(const std::string& config_json)
    : ProcessingStage("TextLengthFilter") {
    const stage_detail::StageConfig config("TextLengthFilter", config_json);
    config.reject_unknown({"min_length", "max_length", "text_field", "name", "cpus", "gpus",
                           "gpu_memory_gb", "is_spmd", "batch_size", "num_workers", "num_workers_per_node",
                           "runtime_env"});
    const std::map<std::string, std::string> kwargs = config.with_kwargs();
    if (kwargs.count("name")) {
        set_name(kwargs.at("name"));
    }
    runtime_env_ = stage_runtime_env(config);
    resources_ = resources_from_config(config);
    has_min_length_ = config.has("min_length");
    min_length_ = config.integer("min_length", 0);
    has_max_length_ = config.has("max_length");
    max_length_ = config.integer("max_length", 0);
    if (has_min_length_ && min_length_ < 0) {
        throw std::invalid_argument("min_length must be nonnegative");
    }
    if (has_max_length_ && max_length_ < 0) {
        throw std::invalid_argument("max_length must be nonnegative");
    }
    if (has_min_length_ && has_max_length_ && min_length_ > max_length_) {
        throw std::invalid_argument("minimum text length exceeds maximum text length");
    }
    text_field_ = config.text("text_field").empty() ? "text" : config.text("text_field");
    has_num_workers_ = config.has("num_workers");
    num_workers_ = config.integer("num_workers", 0);
    has_num_workers_per_node_ = config.has("num_workers_per_node");
    num_workers_per_node_ = config.number("num_workers_per_node", 0.0);
}

DocumentBatch TextLengthFilterStage::process_data(DocumentBatch batch) {
    std::size_t kept = 0;
    for (std::size_t row = 0; row < batch.records.size(); ++row) {
        const std::size_t length = code_point_count(text_value(batch.records[row], text_field_));
        const bool keep =
            (!has_min_length_ || static_cast<long long>(length) >= min_length_) &&
            (!has_max_length_ || static_cast<long long>(length) <= max_length_);
        if (keep) {
            if (row != kept) {
                batch.records[kept] = std::move(batch.records[row]);
            }
            ++kept;
        }
    }
    batch.records.resize(kept);
    return batch;
}

// ---- ExactDuplicates ----------------------------------------------------------------------

ExactDedupStage::ExactDedupStage(const std::string& config_json)
    : ProcessingStage("ExactDuplicates") {
    // Deduplication fans in across every input partition, so its output for one partition depends on
    // the others: it is not source-attributable and cannot run under checkpoint_path (upstream
    // ExactDuplicates / shuffle stages set is_resumable = False).
    is_resumable = false;
    const stage_detail::StageConfig config("ExactDuplicates", config_json);
    config.reject_unknown({"text_field", "normalize_text", "batch_size", "name", "cpus", "gpus",
                           "gpu_memory_gb", "is_spmd", "num_workers", "num_workers_per_node", "runtime_env"});
    const std::map<std::string, std::string> kwargs = config.with_kwargs();
    if (kwargs.count("name")) {
        set_name(kwargs.at("name"));
    }
    runtime_env_ = stage_runtime_env(config);
    resources_ = resources_from_config(config);
    batch_size_ = config.integer("batch_size", 1);
    if (batch_size_ <= 0) {
        throw std::invalid_argument("batch_size must be positive");
    }
    text_field_ = config.text("text_field").empty() ? "text" : config.text("text_field");
    normalize_text_ = config.boolean("normalize_text", false);
    has_num_workers_ = config.has("num_workers");
    num_workers_ = config.integer("num_workers", 0);
    has_num_workers_per_node_ = config.has("num_workers_per_node");
    num_workers_per_node_ = config.number("num_workers_per_node", 0.0);
}

DocumentBatch ExactDedupStage::process_data(DocumentBatch batch) {
    // Called once with the whole input (is_barrier): a per-batch seen-set would only remove
    // duplicates within one batch, so the dedup runs over every record at once.
    return exact_dedup_whole_input(std::move(batch), text_field_, normalize_text_);
}

}  // namespace curator
