// Driver-side pipeline description for the Ray backend (include/curator/backends/pipeline_spec.h).

#include "curator/backends/pipeline_spec.h"

#include "curator/backends/utils.h"
#include "curator/backends/xenna/executor.h"
#include "curator/stages/config_json.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/registry.h"

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        throw std::invalid_argument("cannot read pipeline file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Pipeline object with the stage list, plus the optional output options.
struct PipelineBody {
    std::vector<std::string> stages;
    std::string output;  // raw object fragment, empty when absent
};

PipelineBody parse_body(const std::string& json) {
    const std::string trimmed = [&] {
        std::size_t first = json.find_first_not_of(" \t\r\n");
        if (first == std::string::npos) {
            throw std::invalid_argument("pipeline description is empty");
        }
        const std::size_t last = json.find_last_not_of(" \t\r\n");
        return json.substr(first, last - first + 1);
    }();

    PipelineBody body;
    if (trimmed[0] == '[') {
        body.stages = decode_json_array(trimmed);
        return body;
    }
    if (trimmed[0] != '{') {
        throw std::invalid_argument("pipeline description must be a JSON object or array");
    }
    const JsonMap object = decode_json_object(trimmed);
    const auto stages_it = object.find("stages");
    if (stages_it == object.end() && object.find("output") == object.end()) {
        // A single stage object: every key is a stage key.
        body.stages.push_back(trimmed);
        return body;
    }
    for (const auto& entry : object) {
        if (entry.first == "stages") {
            if (!detail::fragment_is_array(entry.second)) {
                throw std::invalid_argument("pipeline 'stages' must be an array");
            }
            body.stages = decode_json_array(entry.second);
        } else if (entry.first == "output") {
            if (!detail::fragment_is_object(entry.second)) {
                throw std::invalid_argument("pipeline 'output' must be an object");
            }
            body.output = entry.second;
        } else {
            throw std::invalid_argument("unknown pipeline key: " + entry.first);
        }
    }
    return body;
}

}  // namespace

ExecutionMode execution_mode_from_name(const std::string& name) {
    if (name == "streaming") {
        return ExecutionMode::kStreaming;
    }
    if (name == "batch") {
        return ExecutionMode::kBatch;
    }
    if (name == "serving") {
        return ExecutionMode::kServing;
    }
    throw std::invalid_argument("execution_mode must be 'streaming', 'batch' or 'serving', got '" + name + "'");
}

PipelineOptions read_pipeline_options(const JsonMap& config) {
    // XennaExecutor._get_pipeline_config: a present key wins, an absent one keeps the default, and
    // an unknown key is ignored (the upstream config is a plain dict).
    const auto value_of = [&config](const char* key) { return xenna_pipeline_config(&config, key); };

    PipelineOptions options;
    const std::string mode = value_of("execution_mode");
    if (detail::fragment_is_string(mode)) {
        options.execution_mode = execution_mode_from_name(decode_json_string(mode));
    } else if (!detail::fragment_is_null(mode)) {
        throw std::invalid_argument("pipeline config 'execution_mode' must be a string");
    }
    const auto number_of = [](const char* key, const std::string& fragment, const char* target) {
        if (!detail::fragment_is_number(fragment)) {
            throw std::invalid_argument(std::string("pipeline config '") + key + "' must be " +
                                        target);
        }
        return detail::fragment_to_double(fragment);
    };
    options.logging_interval_s = static_cast<long long>(
        number_of("logging_interval", value_of("logging_interval"), "a number"));
    const std::string ignore = value_of("ignore_failures");
    if (ignore != "true" && ignore != "false") {
        throw std::invalid_argument("pipeline config 'ignore_failures' must be a boolean");
    }
    options.ignore_failures = ignore == "true";
    options.cpu_allocation_percentage = number_of("cpu_allocation_percentage",
                                                  value_of("cpu_allocation_percentage"),
                                                  "a number");
    options.autoscale_interval_s =
        number_of("autoscale_interval_s", value_of("autoscale_interval_s"), "a number");
    return options;
}

PipelineDescription parse_pipeline_description(const std::string& json) {
    const PipelineBody body = parse_body(json);

    PipelineDescription description;
    for (const std::string& fragment : body.stages) {
        stage_detail::StageConfig stage("pipeline stage", fragment);
        stage.reject_unknown({"name", "class", "config", "stage_spec"});
        StageSpec spec;
        spec.class_name = stage.text("class");
        if (spec.class_name.empty()) {
            throw std::invalid_argument("pipeline stage is missing 'class'");
        }
        spec.name = stage.text("name").empty() ? spec.class_name : stage.text("name");
        const std::string config = stage.raw("config");
        if (config.empty()) {
            spec.config_json = "{}";
        } else if (!detail::fragment_is_object(config)) {
            throw std::invalid_argument("pipeline stage 'config' must be an object");
        } else {
            spec.config_json = config;
        }
        const std::string stage_spec = stage.raw("stage_spec");
        if (!stage_spec.empty()) {
            if (!detail::fragment_is_object(stage_spec)) {
                throw std::invalid_argument("pipeline stage 'stage_spec' must be an object");
            }
            spec.stage_spec_json = stage_spec;
        }
        description.stages.push_back(spec);
    }
    if (description.stages.empty()) {
        throw std::invalid_argument("pipeline has no stages");
    }

    if (!body.output.empty()) {
        stage_detail::StageConfig output("pipeline output", body.output);
        output.reject_unknown({"fields", "force_ascii"});
        description.output.fields = output.string_array("fields");
        description.output.force_ascii = output.boolean("force_ascii");
    }
    return description;
}

PipelineDescription read_pipeline_description(const std::string& path) {
    return parse_pipeline_description(read_file(path));
}

std::vector<StagePlan> plan_stages(const std::vector<StageSpec>& specs, long long node_count) {
    if (node_count < 1) {
        throw std::invalid_argument("node_count must be at least 1");
    }
    std::vector<StagePlan> plans;
    plans.reserve(specs.size());
    for (const StageSpec& spec : specs) {
        // The driver builds the stage once: an invalid config must fail before anything is
        // submitted, and the plan's sizing comes from the stage itself (not a second parser).
        const std::shared_ptr<ProcessingStage> stage = build_stage(spec.class_name, spec.config_json);
        // XennaExecutor.execute() sizing block, in upstream order (validate_xenna_stage_sizing):
        // a stage may not set num_workers inside its own stage spec, the per-node value from the
        // stage method and the legacy spec key are mutually exclusive, and num_workers() conflicts
        // with either per-node source.
        // An explicit "stage_spec" in the pipeline JSON replaces the stage's xenna_stage_spec(); that
        // is the only way a JSON-described pipeline can set the per-stage knobs.
        const std::string stage_spec_json =
            spec.stage_spec_json.empty() ? stage->xenna_stage_spec() : spec.stage_spec_json;
        const JsonMap stage_spec = decode_json_object(stage_spec_json.empty() ? "{}" : stage_spec_json);
        const XennaStageSizing sizing =
            validate_xenna_stage_sizing(spec.name, stage_spec, stage->has_num_workers(),
                                        stage->num_workers(), stage->has_num_workers_per_node(),
                                        stage->num_workers_per_node());

        StagePlan plan;
        plan.name = spec.name;
        plan.class_name = spec.class_name;
        plan.config_json = spec.config_json;
        plan.barrier = stage->is_barrier();
        plan.is_resumable = stage->is_resumable;
        plan.batch_size = (stage->has_batch_size() && stage->batch_size() > 0) ? stage->batch_size() : 1;
        if (sizing.has_num_workers) {
            if (sizing.num_workers < 1) {
                throw std::invalid_argument("Stage " + spec.name +
                                            " num_workers() must be at least 1");
            }
            plan.num_workers = sizing.num_workers;
        } else if (sizing.has_num_workers_per_node) {
            plan.num_workers = get_num_workers_for_nodes(sizing.num_workers_per_node, node_count,
                                                         spec.name);
        }
        plan.resources = stage->resources();
        // XennaStageAdapter.env_info: the stage's own runtime_env is what its actors receive.
        plan.runtime_env_json = stage->runtime_env();

        // StageSpec's Optional knobs, copied verbatim from the stage spec (StageSpec(...) in
        // XennaExecutor.execute()); None stays a has_* = false so the pipeline default applies.
        const auto optional_int = [&](const char* key, bool* has, long long* out) {
            const auto it = stage_spec.find(key);
            if (it == stage_spec.end() || detail::fragment_is_null(it->second)) {
                return;
            }
            if (!detail::fragment_is_int(it->second)) {
                throw std::invalid_argument("Stage " + spec.name + " stage spec key '" + key +
                                            "' must be an integer");
            }
            *has = true;
            *out = detail::fragment_to_int(it->second);
        };
        const auto optional_bool = [&](const char* key, bool* has, bool* out) {
            const auto it = stage_spec.find(key);
            if (it == stage_spec.end() || detail::fragment_is_null(it->second)) {
                return;
            }
            if (it->second != "true" && it->second != "false") {
                throw std::invalid_argument("Stage " + spec.name + " stage spec key '" + key +
                                            "' must be a boolean");
            }
            *has = true;
            *out = it->second == "true";
        };
        optional_int("num_setup_attempts_python", &plan.has_num_setup_attempts_python,
                     &plan.num_setup_attempts_python);
        optional_int("num_run_attempts_python", &plan.has_num_run_attempts_python,
                     &plan.num_run_attempts_python);
        optional_bool("ignore_failures", &plan.has_ignore_failures, &plan.ignore_failures);
        optional_bool("reset_workers_on_failure", &plan.has_reset_workers_on_failure,
                      &plan.reset_workers_on_failure);
        optional_int("slots_per_actor", &plan.has_slots_per_actor, &plan.slots_per_actor);
        optional_int("worker_max_lifetime_m", &plan.has_worker_max_lifetime_m,
                     &plan.worker_max_lifetime_m);
        optional_int("worker_restart_interval_m", &plan.has_worker_restart_interval_m,
                     &plan.worker_restart_interval_m);
        const auto setup_failure_it = stage_spec.find("max_setup_failure_percentage");
        if (setup_failure_it != stage_spec.end() &&
            !detail::fragment_is_null(setup_failure_it->second)) {
            if (!detail::fragment_is_number(setup_failure_it->second)) {
                throw std::invalid_argument("Stage " + spec.name +
                                            " stage spec key 'max_setup_failure_percentage' must "
                                            "be a number");
            }
            plan.has_max_setup_failure_percentage = true;
            plan.max_setup_failure_percentage = detail::fragment_to_double(setup_failure_it->second);
        }
        plans.push_back(plan);
    }
    return plans;
}

void check_accelerator_gate(const std::vector<StagePlan>& plans, bool allow_gpu, bool allow_spmd) {
    for (const StagePlan& plan : plans) {
        if (plan.barrier) {
            continue;
        }
        if (plan.resources.is_spmd && !allow_spmd) {
            throw std::invalid_argument("stage " + plan.name +
                                        " is an SPMD stage: SPMD is off by default; pass --allow-spmd to run it");
        }
        if (plan.resources.gpus > 0 && !allow_gpu) {
            throw std::invalid_argument("stage " + plan.name +
                                        " requests GPUs: GPU stages are off by default; pass --allow-gpu to run them");
        }
    }
}

// The eight Optional StageSpec fields, with the pipeline-config fallback upstream's
// StageSpec.override_with_pipeline_params applies. cosmos_xenna's PipelineConfig defaults are
// num_setup_attempts_python=1, num_run_attempts_python=1, the two failure flags false,
// slots_per_actor=2, worker_max_lifetime_m=0, worker_restart_interval_m=1 and no
// max_setup_failure_percentage.
long long stage_num_setup_attempts(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_num_setup_attempts_python ? plan.num_setup_attempts_python : 1;
}

long long stage_num_run_attempts(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_num_run_attempts_python ? plan.num_run_attempts_python : 1;
}

bool stage_ignore_failures(const StagePlan& plan, const PipelineOptions& options) {
    return plan.has_ignore_failures ? plan.ignore_failures : options.ignore_failures;
}

bool stage_reset_workers_on_failure(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_reset_workers_on_failure ? plan.reset_workers_on_failure : false;
}

long long stage_slots_per_actor(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_slots_per_actor ? plan.slots_per_actor : 2;
}

long long stage_worker_max_lifetime_m(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_worker_max_lifetime_m ? plan.worker_max_lifetime_m : 0;
}

long long stage_worker_restart_interval_m(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_worker_restart_interval_m ? plan.worker_restart_interval_m : 1;
}

double stage_max_setup_failure_percentage(const StagePlan& plan, const PipelineOptions&) {
    return plan.has_max_setup_failure_percentage ? plan.max_setup_failure_percentage : 0.0;
}

std::vector<std::string> split_jsonl_batches(const std::string& jsonl, long long batch_size) {
    if (batch_size < 1) {
        throw std::invalid_argument("batch_size must be at least 1");
    }
    std::vector<std::string> batches;
    std::string current;
    long long lines = 0;
    std::size_t start = 0;
    while (start < jsonl.size()) {
        std::size_t end = jsonl.find('\n', start);
        if (end == std::string::npos) {
            end = jsonl.size();
        }
        const std::string line = jsonl.substr(start, end - start);
        start = end == jsonl.size() ? end : end + 1;
        if (line.find_first_not_of(" \t\r") == std::string::npos) {
            continue;
        }
        current += line;
        current.push_back('\n');
        if (++lines == batch_size) {
            batches.push_back(std::move(current));
            current.clear();
            lines = 0;
        }
    }
    if (!current.empty()) {
        batches.push_back(std::move(current));
    }
    return batches;
}

long long count_jsonl_records(const std::string& jsonl) {
    long long count = 0;
    std::size_t start = 0;
    while (start < jsonl.size()) {
        std::size_t end = jsonl.find('\n', start);
        if (end == std::string::npos) {
            end = jsonl.size();
        }
        if (jsonl.substr(start, end - start).find_first_not_of(" \t\r") != std::string::npos) {
            ++count;
        }
        start = end == jsonl.size() ? end : end + 1;
    }
    return count;
}

}  // namespace curator
