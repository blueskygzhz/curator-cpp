// Xenna backend (include/curator/backends/xenna_bridge.h). The driver side only: it lays out the
// segments, runs tools/xenna_runner.py per segment, and runs driver barriers in process.

#include "curator/backends/xenna_bridge.h"

#include "curator/backends/utils.h"
#include "curator/stages/builtin_stages.h"
#include "curator/stages/deduplication/exact_dedup.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"

#include <dirent.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::string shell_quote(const std::string& text) {
    std::string out = "'";
    for (const char c : text) {
        if (c == '\'') {
            out += "'\\''";
        } else {
            out.push_back(c);
        }
    }
    return out + "'";
}

void make_dir(const std::string& path) {
    if (mkdir(path.c_str(), 0755) != 0 && errno != EEXIST) {
        throw std::runtime_error("cannot create directory: " + path);
    }
}

std::string make_work_dir(const std::string& requested) {
    if (!requested.empty()) {
        make_dir(requested);
        return requested;
    }
    const char* tmp = std::getenv("TMPDIR");
    const std::string templ = std::string(tmp != nullptr && *tmp != '\0' ? tmp : "/tmp") + "/curator-xenna-XXXXXX";
    std::vector<char> buffer(templ.begin(), templ.end());
    buffer.push_back('\0');
    if (mkdtemp(buffer.data()) == nullptr) {
        throw std::runtime_error("cannot create a work directory from " + templ);
    }
    return std::string(buffer.data());
}

void write_text(const std::string& path, const std::string& text) {
    std::ofstream out(path, std::ios::binary);
    out << text;
    out.flush();
    if (!out) {
        throw std::runtime_error("cannot write " + path);
    }
}

std::string read_text(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot read " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Batch files are named by their position (000000.jsonl, ...). The runner uses that number as the
// item's sequence number, and Xenna does not keep order, so the names are what restore it.
std::string batch_file_name(std::size_t index) {
    char name[32];
    std::snprintf(name, sizeof name, "%06zu.jsonl", index);
    return name;
}

void write_batches(const std::string& dir, const std::vector<std::string>& batches) {
    make_dir(dir);
    for (std::size_t i = 0; i < batches.size(); ++i) {
        write_text(dir + "/" + batch_file_name(i), batches[i]);
    }
}

// The runner's output files, in sequence order. A batch Xenna dropped under ignore_failures has no
// file, so it contributes nothing, as it does on the Ray backend.
std::vector<std::string> read_batches(const std::string& dir) {
    std::vector<std::string> names;
    if (DIR* handle = opendir(dir.c_str())) {
        while (dirent* entry = readdir(handle)) {
            const std::string name = entry->d_name;
            if (name.size() > 6 && name.compare(name.size() - 6, 6, ".jsonl") == 0) {
                names.push_back(name);
            }
        }
        closedir(handle);
    } else {
        throw std::runtime_error("cannot list " + dir);
    }
    std::sort(names.begin(), names.end());
    std::vector<std::string> batches;
    batches.reserve(names.size());
    for (const auto& name : names) {
        batches.push_back(read_text(dir + "/" + name));
    }
    return batches;
}

// Env vars one stage's actors receive: the driver-wide set, with the stage's own runtime_env.env_vars
// on top (XennaStageAdapter.env_info forwards the stage's runtime env, which wins on conflicts).
std::string env_object(const std::vector<std::pair<std::string, std::string>>& driver_env,
                       const std::string& stage_runtime_env_json) {
    JsonMap vars;
    for (const auto& entry : driver_env) {
        vars[entry.first] = encode_json_string(entry.second);
    }
    if (!stage_runtime_env_json.empty()) {
        for (const auto& field : decode_json_object(stage_runtime_env_json)) {
            if (field.first == "env_vars") {
                for (const auto& var : decode_json_object(field.second)) {
                    vars[var.first] = var.second;
                }
            }
        }
    }
    std::string out = "{";
    bool first = true;
    for (const auto& var : vars) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out += encode_json_string(var.first) + ":" + var.second;
    }
    return out + "}";
}

// One stage as the runner reads it: name, class, config, resources, batch size, pool size (only when
// the stage fixed it), the StageSpec knobs the pipeline set, and the actor env.
std::string stage_json(const StagePlan& plan, const PipelineOptions& pipeline,
                       const std::vector<std::pair<std::string, std::string>>& driver_env) {
    std::string spec = "{";
    bool first = true;
    const auto add = [&](const std::string& key, const std::string& value) {
        if (!first) {
            spec.push_back(',');
        }
        first = false;
        spec += encode_json_string(key) + ":" + value;
    };
    const auto boolean = [](bool value) { return std::string(value ? "true" : "false"); };
    add("num_setup_attempts_python", std::to_string(stage_num_setup_attempts(plan, pipeline)));
    add("num_run_attempts_python", std::to_string(stage_num_run_attempts(plan, pipeline)));
    add("ignore_failures", boolean(stage_ignore_failures(plan, pipeline)));
    if (plan.has_reset_workers_on_failure) {
        add("reset_workers_on_failure", boolean(plan.reset_workers_on_failure));
    }
    if (plan.has_slots_per_actor) {
        add("slots_per_actor", std::to_string(plan.slots_per_actor));
    }
    if (plan.has_worker_max_lifetime_m) {
        add("worker_max_lifetime_m", std::to_string(plan.worker_max_lifetime_m));
    }
    if (plan.has_worker_restart_interval_m) {
        add("worker_restart_interval_m", std::to_string(plan.worker_restart_interval_m));
    }
    if (plan.has_max_setup_failure_percentage) {
        add("max_setup_failure_percentage", py_float_repr(plan.max_setup_failure_percentage));
    }
    spec += "}";

    std::string out = "{";
    out += "\"name\":" + encode_json_string(plan.name);
    out += ",\"class\":" + encode_json_string(plan.class_name);
    out += ",\"config\":" + plan.config_json;
    out += ",\"cpus\":" + py_float_repr(plan.resources.cpus);
    out += ",\"gpus\":" + py_float_repr(plan.resources.gpus);
    out += ",\"batch_size\":" + std::to_string(plan.batch_size);
    out += ",\"num_workers\":" + (plan.has_num_workers ? std::to_string(plan.num_workers) : std::string("null"));
    out += ",\"stage_spec\":" + spec;
    out += ",\"env_vars\":" + env_object(driver_env, plan.runtime_env_json);
    return out + "}";
}

std::string segment_json(const std::vector<StagePlan>& segment, const PipelineOptions& pipeline,
                         const std::vector<std::pair<std::string, std::string>>& driver_env) {
    std::string out = "[";
    for (std::size_t i = 0; i < segment.size(); ++i) {
        if (i != 0) {
            out.push_back(',');
        }
        out += stage_json(segment[i], pipeline, driver_env);
    }
    return out + "]";
}

// Runs one non-barrier segment through upstream Xenna and returns its output batches in order.
std::vector<std::string> run_segment(const XennaRunOptions& options, const std::string& work_dir,
                                     std::size_t index, const std::vector<StagePlan>& segment,
                                     const std::vector<std::string>& inputs) {
    const std::string dir = work_dir + "/segment-" + std::to_string(index);
    const std::string in_dir = dir + "/in";
    const std::string out_dir = dir + "/out";
    // Items are sub-batches of the first stage's batch size, as the Ray backend splits them. One
    // item is one unit of Xenna's failure handling, so a bad record drops only its own sub-batch.
    std::vector<std::string> items;
    for (const auto& input : inputs) {
        for (auto& sub : split_jsonl_batches(input, segment.front().batch_size)) {
            items.push_back(std::move(sub));
        }
    }
    make_dir(dir);
    write_batches(in_dir, items);
    make_dir(out_dir);
    const std::string segment_path = dir + "/segment.json";
    write_text(segment_path, segment_json(segment, options.pipeline, options.env));

    const bool batch = options.pipeline.execution_mode == ExecutionMode::kBatch;
    std::string command = options.python + " " + shell_quote(options.runner) +
                          " --segment " + shell_quote(segment_path) +
                          " --binary " + shell_quote(options.worker_binary) +
                          " --in-dir " + shell_quote(in_dir) +
                          " --out-dir " + shell_quote(out_dir) +
                          " --execution-mode " + (batch ? "batch" : "streaming") +
                          " --logging-interval " + std::to_string(options.pipeline.logging_interval_s) +
                          " --autoscale-interval " + py_float_repr(options.pipeline.autoscale_interval_s);
    if (options.pipeline.ignore_failures) {
        command += " --ignore-failures";
    }
    if (!options.ray_address.empty()) {
        command += " --ray-address " + shell_quote(options.ray_address);
    }
    if (options.verbose) {
        std::cerr << "curator-ray-api: xenna segment " << index << " (" << segment.size()
                  << " stages, " << inputs.size() << " batches) in " << dir << "\n";
    }
    const int status = std::system(command.c_str());
    if (status == -1 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        throw std::runtime_error("xenna segment " + std::to_string(index) + " failed (" +
                                 (status == -1 ? std::string("could not start the runner")
                                               : "exit " + std::to_string(WEXITSTATUS(status))) +
                                 "); see the runner output above");
    }
    return read_batches(out_dir);
}

// ExactDuplicates barrier: all input batches are needed at once, so the driver deduplicates them in
// process (exact_dedup_whole_input, the same rules as the Ray backend's barrier).
std::vector<std::string> run_barrier(const StagePlan& plan, const std::vector<std::string>& inputs) {
    DocumentBatch merged;
    for (const auto& batch : inputs) {
        if (count_jsonl_records(batch) == 0) {
            continue;
        }
        std::istringstream input(batch);
        DocumentBatch parsed = read_jsonl(input);
        for (auto& record : parsed.records) {
            merged.records.push_back(std::move(record));
        }
        for (const auto& column : parsed.columns) {
            if (std::find(merged.columns.begin(), merged.columns.end(), column) == merged.columns.end()) {
                merged.columns.push_back(column);
            }
        }
    }
    const std::shared_ptr<ProcessingStage> stage = build_stage(plan.class_name, plan.config_json);
    const auto dedup = std::dynamic_pointer_cast<ExactDedupStage>(stage);
    if (!dedup) {
        throw std::logic_error(plan.name + ": ExactDuplicates barrier got a different stage class");
    }
    const DocumentBatch deduplicated =
        exact_dedup_whole_input(std::move(merged), dedup->text_field(), dedup->normalize_text());
    std::ostringstream text;
    write_jsonl(deduplicated, text);
    return {text.str()};
}

long long total_records(const std::vector<std::string>& batches) {
    long long total = 0;
    for (const auto& batch : batches) {
        total += count_jsonl_records(batch);
    }
    return total;
}

}  // namespace

std::vector<std::string> run_xenna_pipeline(const XennaRunOptions& options,
                                            const std::vector<StagePlan>& plans,
                                            const std::vector<std::string>& batches,
                                            std::vector<StageRunStats>* stats) {
    if (plans.empty()) {
        throw std::invalid_argument("pipeline has no stages");
    }
    if (options.runner.empty() || options.worker_binary.empty()) {
        throw std::invalid_argument("the xenna backend needs the runner script and the worker binary");
    }
    const std::string work_dir = make_work_dir(options.work_dir);
    if (options.verbose) {
        std::cerr << "curator-ray-api: xenna work directory " << work_dir << "\n";
    }

    std::vector<StageRunStats> collected(plans.size());
    for (std::size_t s = 0; s < plans.size(); ++s) {
        collected[s].name = plans[s].name;
        collected[s].num_workers = plans[s].has_num_workers ? plans[s].num_workers : 0;
    }

    // Segments run through Xenna; a barrier stage splits them and runs in process.
    std::vector<std::string> current = batches;
    std::size_t segment_start = 0;
    std::size_t segment_index = 0;
    const auto run_pending_segment = [&](std::size_t end) {
        if (end == segment_start) {
            return;
        }
        const std::vector<StagePlan> segment(plans.begin() + segment_start, plans.begin() + end);
        const long long records_in = total_records(current);
        const long long batches_in = static_cast<long long>(current.size());
        current = run_segment(options, work_dir, segment_index++, segment, current);
        // Xenna reports only the segment as a whole, so the counts sit on its first and last stage.
        collected[segment_start].batches_in = batches_in;
        collected[segment_start].records_in = records_in;
        collected[end - 1].batches_out = static_cast<long long>(current.size());
        collected[end - 1].records_out = total_records(current);
        segment_start = end;
    };
    for (std::size_t s = 0; s < plans.size(); ++s) {
        if (plans[s].class_name != "ExactDuplicates") {
            continue;
        }
        run_pending_segment(s);
        collected[s].batches_in = static_cast<long long>(current.size());
        collected[s].records_in = total_records(current);
        current = run_barrier(plans[s], current);
        collected[s].batches_out = static_cast<long long>(current.size());
        collected[s].records_out = total_records(current);
        segment_start = s + 1;
    }
    run_pending_segment(plans.size());

    if (stats != nullptr) {
        *stats = std::move(collected);
    }
    return current;
}

}  // namespace curator
