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

PipelineDescription parse_pipeline_description(const std::string& json) {
    const PipelineBody body = parse_body(json);

    PipelineDescription description;
    for (const std::string& fragment : body.stages) {
        stage_detail::StageConfig stage("pipeline stage", fragment);
        stage.reject_unknown({"name", "class", "config"});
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
        const std::string stage_spec_json = stage->xenna_stage_spec();
        const JsonMap stage_spec = decode_json_object(stage_spec_json.empty() ? "{}" : stage_spec_json);
        const XennaStageSizing sizing =
            validate_xenna_stage_sizing(spec.name, stage_spec, stage->has_num_workers(),
                                        stage->num_workers(), stage->has_num_workers_per_node(),
                                        stage->num_workers_per_node());

        StagePlan plan;
        plan.name = spec.name;
        plan.class_name = spec.class_name;
        plan.config_json = spec.config_json;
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
        plans.push_back(plan);
    }
    return plans;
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
