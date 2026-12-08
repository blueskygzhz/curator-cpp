// RayExecutor: the libray_api-backed executor backend. Runs a pipeline as one Ray actor pool per
// stage (the C++ counterpart of the upstream Xenna stage specs and their actor pools): every stage
// gets num_workers() actors, each actor rebuilds the stage from its registry identity on first use
// and processes the batches assigned to it, and the batches a stage produces feed the next stage.
//
// Only compiled into the curator-ray-api targets (C++17; see src/ray_api/CMakeLists.txt).

#include "curator/backends/ray.h"

#include "curator/backends/utils.h"
#include "curator/stages/builtin_stages.h"
#include "curator/stages/deduplication/exact_dedup.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"

#include <ray/api.h>

#include "ray_api/stage_actor.h"  // StageActor: shared driver/worker declaration

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str());
    if (!in) {
        throw std::invalid_argument("cannot read config file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Executor-config env_vars -> ordered env pairs (--env-vars merged last upstream).
//
// The merged config is the same object upstream's XennaExecutor receives, so its pipeline keys
// (execution_mode, logging_interval, ignore_failures, cpu_allocation_percentage,
// autoscale_interval_s) are read from it here with _get_pipeline_config semantics.
std::vector<std::pair<std::string, std::string>> merge_task_env(
    const JsonMap* base_config, const JsonMap* override_config, const std::string& env_vars,
    PipelineOptions* pipeline, bool* has_pipeline_config) {
    const JsonMap merged = merge_executor_configs(base_config, override_config);

    warn_on_env_var_override(base_config, &merged);

    const auto nwpn = merged.find("num_workers_per_node");
    if (nwpn != merged.end() && nwpn->second != "null") {
        if (!detail::fragment_is_number(nwpn->second)) {
            throw std::invalid_argument(
                "num_workers_per_node for stage curator-ray-api must be a positive number.");
        }
        validate_num_workers_per_node(true, detail::fragment_to_double(nwpn->second),
                                      "curator-ray-api");
    }

    std::vector<std::pair<std::string, std::string>> env;
    const auto env_it = merged.find("runtime_env");
    if (env_it != merged.end() && detail::fragment_is_object(env_it->second)) {
        const JsonMap runtime_env = decode_json_object(env_it->second);
        const auto vars_it = runtime_env.find("env_vars");
        if (vars_it != runtime_env.end() && detail::fragment_is_object(vars_it->second)) {
            for (const auto& var : decode_json_object(vars_it->second)) {
                env.emplace_back(var.first, decode_json_string(var.second));
            }
        }
    }
    if (!env_vars.empty()) {
        // --env-vars JSON object, merged last (wins over config env_vars).
        for (const auto& var : decode_json_object(env_vars)) {
            env.emplace_back(var.first, decode_json_string(var.second));
        }
    }

    // Pipeline-level knobs live in the same config object upstream hands to XennaExecutor.
    *pipeline = read_pipeline_options(merged);
    *has_pipeline_config = false;
    for (const char* key : {"execution_mode", "logging_interval", "ignore_failures",
                            "cpu_allocation_percentage", "autoscale_interval_s"}) {
        if (merged.find(key) != merged.end()) {
            *has_pipeline_config = true;
            break;
        }
    }
    return env;
}

// Actor runtime env for one stage, mirroring the two upstream sources: the driver-wide env (the
// merged executor-config runtime_env.env_vars plus --env-vars, which is this port's executor-level
// knob) and XennaStageAdapter.env_info — the stage's own ProcessingStage.runtime_env(), forwarded
// verbatim to that stage's actors and winning on key conflicts.
//
// Returns false when nothing is set: passing a default-constructed RuntimeEnv still serialises an
// (invalid) runtime env spec, and Ray then fails the actor with "its associated runtime env failed
// to be created".
bool actor_runtime_env(const std::vector<std::pair<std::string, std::string>>& env,
                       const std::string& stage_runtime_env_json, ray::RuntimeEnv* runtime_env) {
    JsonMap env_vars;
    for (const auto& entry : env) {
        env_vars[entry.first] = entry.second;
    }
    JsonMap other_fields;
    if (!stage_runtime_env_json.empty()) {
        for (const auto& field : decode_json_object(stage_runtime_env_json)) {
            if (field.first == "env_vars") {
                // Upstream replaces rather than deep-merges the stage's env_vars object; keep the
                // driver-wide vars as the base so both sets reach the actor.
                if (!detail::fragment_is_object(field.second)) {
                    throw std::invalid_argument("stage runtime_env 'env_vars' must be an object");
                }
                for (const auto& var : decode_json_object(field.second)) {
                    env_vars[var.first] = decode_json_string(var.second);
                }
            } else {
                other_fields[field.first] = field.second;
            }
        }
    }
    if (env_vars.empty() && other_fields.empty()) {
        return false;
    }
    if (!env_vars.empty()) {
        std::string json = "{";
        bool first = true;
        for (const auto& var : env_vars) {
            if (!first) {
                json.push_back(',');
            }
            first = false;
            json += encode_json_string(var.first) + ":" + encode_json_string(var.second);
        }
        json.push_back('}');
        runtime_env->SetJsonStr("env_vars", json);
    }
    for (const auto& field : other_fields) {
        // pip / working_dir / conda / ... are Ray runtime_env plugins; pass them through as the
        // raw JSON value they arrived as.
        runtime_env->SetJsonStr(field.first, field.second);
    }
    return true;
}

bool has_prefix(const std::string& text, const std::string& prefix) {
    return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

}  // namespace

RayExecutor::RayExecutor(const RayExecutorOptions& options)
    : options_(options), initialized_(false) {
    if (options_.node_count < 1) {
        throw std::invalid_argument("node_count must be at least 1");
    }
    // Executor configs are processed here, in C++, against the ported backends/utils.py logic
    // (the same authority the other backends use).
    JsonMap base_config, override_config;
    const JsonMap* base_ptr = nullptr;
    const JsonMap* override_ptr = nullptr;
    if (!options_.existing_executor_config.empty()) {
        base_config = decode_json_object(read_file(options_.existing_executor_config));
        base_ptr = &base_config;
    }
    if (!options_.executor_config.empty()) {
        override_config = decode_json_object(read_file(options_.executor_config));
        override_ptr = &override_config;
    }
    env_ = merge_task_env(base_ptr, override_ptr, options_.env_vars, &options_.pipeline,
                          &options_.has_pipeline_config);
    pipeline_ = options_.pipeline;
}

RayExecutor::~RayExecutor() {
    if (initialized_) {
        ray::Shutdown();
    }
}

void RayExecutor::init(const std::string& code_search_path) {
    ray::RayConfig config;
    config.code_search_path = {code_search_path};

    // Upstream ray.init() job runtime env: keep Ray from overriding CUDA_VISIBLE_DEVICES so the
    // executor manages accelerator env vars itself (backends/xenna/executor.py).
    ray::RuntimeEnv job_runtime_env;
    job_runtime_env.SetJsonStr("env_vars",
                               "{\"RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES\":\"1\"}");
    config.runtime_env = job_runtime_env;

    // Two requirements verified against a live 2.60 cluster (both silent failures otherwise):
    //  * Token auth needs RAY_AUTH_MODE to select the loader; RAY_AUTH_TOKEN alone is ignored when
    //    the mode is "disabled" (the default), which surfaces as InvalidAuthToken. Checked here so
    //    the failure names the cause.
    //  * config.address must be the address the *nodes* registered with (the --node-ip-address in
    //    the raylet command line), not 127.0.0.1: the driver looks up its node by that address and
    //    otherwise retries forever with "Some processes that the driver needs to connect to have
    //    not registered with GCS".
    if ((std::getenv("RAY_AUTH_TOKEN") != nullptr ||
         std::getenv("RAY_AUTH_TOKEN_PATH") != nullptr) &&
        std::getenv("RAY_AUTH_MODE") == nullptr) {
        std::cerr << "curator-ray-api: RAY_AUTH_TOKEN is set but RAY_AUTH_MODE is not; "
                     "libray_api only loads the token when RAY_AUTH_MODE=token\n";
    }

    // libray_api's config.address takes a literal host:port GCS address —
    // "auto" (the RAY_ADDRESS default) is not supported by that layer.
    std::string address = options_.address;
    if (address.empty()) {
        const char* from_env = std::getenv("RAY_ADDRESS");
        if (from_env != nullptr) {
            address = from_env;
        }
    }
    if (!address.empty()) {
        const std::string prefix = "ray://";
        if (address.compare(0, prefix.size(), prefix) == 0) {
            address = address.substr(prefix.size());
        }
        if (address == "auto") {
            throw std::invalid_argument(
                "RAY_ADDRESS=auto is not supported by libray_api; "
                "pass an explicit address (host:port)");
        }
        config.address = address;
    }

    // Only the program name is forwarded: libray_api's absl flags would reject the embedding
    // driver's own command-line options.
    const char* ray_argv[] = {"curator-ray-api", nullptr};
    ray::Init(config, 1, const_cast<char**>(ray_argv));
    initialized_ = true;
}

std::vector<std::string> RayExecutor::run_stage(const StagePlan& plan,
                                                const std::vector<std::string>& batches,
                                                StageRunStats* stats) {
    stats->name = plan.name;
    stats->num_workers = plan.num_workers;
    stats->batches_in = static_cast<long long>(batches.size());
    for (const auto& batch : batches) {
        stats->records_in += count_jsonl_records(batch);
    }

    std::vector<std::string> stage_batches;
    for (const auto& batch : batches) {
        std::vector<std::string> split = split_jsonl_batches(batch, plan.batch_size);
        stage_batches.insert(stage_batches.end(), std::make_move_iterator(split.begin()),
                             std::make_move_iterator(split.end()));
    }

    // One actor pool: num_workers actors, each rebuilding the stage from name + config.
    // StageSpec.slots_per_actor becomes the actor's max_concurrency: the number of batches one actor
    // processes at the same time, which is exactly what the upstream pool's slots mean.
    const long long slots = stage_slots_per_actor(plan, pipeline_);
    const bool ignore_failures = stage_ignore_failures(plan, pipeline_);
    // The retry config every actor of this stage gets at construction (ray_api/stage_actor.h):
    // cosmos_xenna's num_setup_retries / num_run_retries / restart_workers_on_failure, resolved
    // the same way stage_slots_per_actor and stage_ignore_failures already are.
    const std::string retry_config_json =
        std::string("{\"num_setup_attempts\":") +
        std::to_string(stage_num_setup_attempts(plan, pipeline_)) +
        ",\"num_run_attempts\":" + std::to_string(stage_num_run_attempts(plan, pipeline_)) +
        ",\"ignore_failures\":" + (ignore_failures ? "true" : "false") +
        ",\"reset_workers_on_failure\":" +
        (stage_reset_workers_on_failure(plan, pipeline_) ? "true" : "false") + "}";
    ray::RuntimeEnv runtime_env;
    const bool has_runtime_env =
        actor_runtime_env(env_, plan.runtime_env_json, &runtime_env);
    // Generation suffix on the actor name: a replaced actor (see restart_slot below) must not
    // collide with the name of the one it is killing, which Ray may not have released yet.
    std::vector<long long> generation(static_cast<std::size_t>(plan.num_workers), 0);
    const auto create_actor = [&](std::size_t slot) {
        auto creator = ray::Actor(StageActor::FactoryCreate);
        creator.SetName(plan.name + "-" + std::to_string(slot) + "-g" +
                        std::to_string(generation[slot]))
            .SetMaxRestarts(0);
        if (slots > 1) {
            creator.SetMaxConcurrency(static_cast<int>(slots));
        }
        // The stage's Resources are the actor options, like the upstream stage spec (cpus defaults
        // to 1.0; GPU quantities only when the stage asks for a device).
        creator.SetResource("CPU", plan.resources.cpus);
        if (plan.resources.gpus > 0) {
            creator.SetResource("GPU", plan.resources.gpus);
        }
        if (has_runtime_env) {
            creator.SetRuntimeEnv(runtime_env);
        }
        return creator.Remote(plan.class_name, plan.config_json, retry_config_json);
    };
    std::vector<ray::ActorHandle<StageActor>> actors;
    actors.reserve(static_cast<std::size_t>(plan.num_workers));
    for (long long index = 0; index < plan.num_workers; ++index) {
        actors.push_back(create_actor(static_cast<std::size_t>(index)));
    }

    // Round-robin assignment keeps every actor busy while the output order stays a pure function of
    // the input order (batch i's actor is i % pool size).
    std::vector<std::string> outputs(stage_batches.size());
    std::vector<ray::ObjectRef<std::string>> in_flight;
    std::vector<std::size_t> in_flight_index;
    const std::size_t window = std::max<std::size_t>(1, options_.max_in_flight_per_stage);
    long long failures = 0;
    std::vector<bool> restart_needed(actors.size(), false);

    const auto drain_front = [&](bool blocking) {
        while (!in_flight.empty() && (blocking || in_flight.size() >= window)) {
            const std::size_t index = in_flight_index.front();
            std::string result;
            try {
                std::shared_ptr<std::string> value = in_flight.front().Get();
                if (value) {
                    result = *value;
                }
            } catch (const std::exception& error) {
                result = std::string("ERR\n") + error.what();
            }
            in_flight.erase(in_flight.begin());
            in_flight_index.erase(in_flight_index.begin());
            if (has_prefix(result, "OK\n")) {
                outputs[index] = result.substr(3);
            } else if (has_prefix(result, "ERRRESTART\n")) {
                // StageSpec.reset_workers_on_failure under ignore_failures: drop the batch like any
                // other ignored failure, and flag this actor's slot for replacement
                // (cosmos_xenna.ray_utils.actor_pool deletes the worker group on this signal).
                ++failures;
                std::cerr << "curator-ray-api: " << plan.name << " batch " << index
                          << " failed, restarting worker: " << result.substr(11) << "\n";
                outputs[index].clear();
                restart_needed[index % actors.size()] = true;
            } else if (has_prefix(result, "ERR\n")) {
                ++failures;
                std::cerr << "curator-ray-api: " << plan.name << " batch " << index
                          << " failed: " << result.substr(4) << "\n";
                if (ignore_failures) {
                    // StageSpec.ignore_failures: the batch does not stop the pipeline. Drop it like
                    // the upstream pool does with a failed task, rather than forwarding input the
                    // stage already rejected.
                    outputs[index].clear();
                }
            } else {
                ++failures;
                std::cerr << "curator-ray-api: " << plan.name << " batch " << index
                          << " returned an unexpected result (" << result.size()
                          << " bytes): " << result.substr(0, 200) << "\n";
                if (ignore_failures) {
                    outputs[index].clear();
                }
            }
        }
    };

    // Replaces every actor flagged by a prior ERRRESTART result. Forces a full drain of whatever
    // is still in flight first: round-robin assignment means another already-submitted batch can
    // be running on the very actor being replaced, and killing it out from under that call would
    // orphan the future. Restarts are an exceptional path (ignore_failures + a batch that still
    // failed after its retries), so stalling the pool briefly here is an acceptable trade for not
    // having to track in-flight tasks per actor slot.
    const auto replace_restarted_actors = [&]() {
        if (std::find(restart_needed.begin(), restart_needed.end(), true) == restart_needed.end()) {
            return;
        }
        drain_front(true);
        for (std::size_t slot = 0; slot < actors.size(); ++slot) {
            if (!restart_needed[slot]) {
                continue;
            }
            actors[slot].Kill();
            ++generation[slot];
            actors[slot] = create_actor(slot);
            restart_needed[slot] = false;
        }
    };

    for (std::size_t index = 0; index < stage_batches.size(); ++index) {
        drain_front(false);
        replace_restarted_actors();
        auto& actor = actors[index % actors.size()];
        in_flight.push_back(actor.Task(&StageActor::ProcessBatch).Remote(std::move(stage_batches[index])));
        in_flight_index.push_back(index);
    }
    while (!in_flight.empty()) {
        drain_front(true);
    }
    replace_restarted_actors();

    for (auto& actor : actors) {
        actor.Kill();
    }

    if (failures != 0 && !ignore_failures) {
        throw std::runtime_error(plan.name + ": " + std::to_string(failures) + "/" +
                                 std::to_string(outputs.size()) + " batches failed");
    }
    if (failures != 0) {
        stats->failures = failures;
    }

    stage_batches.clear();
    stats->batches_out = static_cast<long long>(outputs.size());
    for (const auto& output : outputs) {
        stats->records_out += count_jsonl_records(output);
    }
    return outputs;
}

// ExactDuplicates is a whole-input barrier (ExactDedupStage): deduplication needs every record of the
// stage input at once, so the driver merges the batches in input order, removes duplicates across
// all of them (exact_dedup_whole_input, the CLI's exact-dedup + remove-duplicates rules), and emits
// one batch. No actor pool is started for this stage, so its num_workers/batch_size do not apply.
std::vector<std::string> run_exact_dedup_barrier(const StagePlan& plan,
                                                 const std::vector<std::string>& batches,
                                                 StageRunStats* stats) {
    stats->name = plan.name;
    stats->batches_in = static_cast<long long>(batches.size());
    DocumentBatch merged;
    for (const auto& batch : batches) {
        stats->records_in += count_jsonl_records(batch);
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
    stats->batches_out = 1;
    stats->records_out = count_jsonl_records(text.str());
    return {text.str()};
}

std::vector<std::string> RayExecutor::run_pipeline(const std::vector<StagePlan>& plans,
                                                   const std::vector<std::string>& batches,
                                                   std::vector<StageRunStats>* stats) {
    if (plans.empty()) {
        throw std::invalid_argument("pipeline has no stages");
    }
    if (!initialized_) {
        throw std::logic_error("RayExecutor::run_pipeline called before init()");
    }
    std::vector<StageRunStats> collected;
    collected.reserve(plans.size());
    if (options_.verbose) {
        // XennaExecutor logs the resolved execution mode before running (and applies the other
        // knobs: per-stage slots, ignore_failures). Streaming and batch scheduling both run the
        // stages over their whole input here, so the mode is reported, not switched on.
        std::cerr << "curator-ray-api: execution mode "
                  << (pipeline_.execution_mode == ExecutionMode::kBatch ? "BATCH" : "STREAMING")
                  << " (stages run one after another)\n";
    }
    std::vector<std::string> current = batches;
    for (std::size_t index = 0; index < plans.size(); ++index) {
        collected.push_back(StageRunStats());
        if (plans[index].class_name == "ExactDuplicates") {
            current = run_exact_dedup_barrier(plans[index], current, &collected.back());
        } else {
            current = run_stage(plans[index], current, &collected.back());
        }
        if (options_.verbose) {
            const StageRunStats& done = collected.back();
            std::cerr << "curator-ray-api: stage " << index << " " << done.name << " ("
                      << done.num_workers << " workers) " << done.batches_in << " -> "
                      << done.batches_out << " batches, " << done.records_in << " -> "
                      << done.records_out << " records\n";
        }
    }
    if (stats != nullptr) {
        *stats = std::move(collected);
    }
    return current;
}

}  // namespace curator
