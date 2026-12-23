// RayExecutor: the libray_api-backed executor backend. Runs a pipeline as one Ray actor pool per
// stage (the C++ counterpart of the upstream Xenna stage specs and their actor pools): every stage
// gets num_workers() actors, each actor rebuilds the stage from its registry identity on first use
// and processes the batches assigned to it, and the batches a stage produces feed the next stage.
//
// Only compiled into the curator-ray-api targets (C++17; see src/ray_api/CMakeLists.txt).

#include "curator/backends/ray.h"

#include "curator/backends/utils.h"
#include "curator/stages/builtin_stages.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/batch.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_loop.h"

#include <ray/api.h>

#include "ray_api/ray_actor_runtime.h"  // RayActorRuntime: the streaming loop's ActorRuntime on Ray
#include "ray_api/stage_actor.h"  // StageActor: shared driver/worker declaration

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <chrono>
#include <deque>
#include <limits>
#include <map>
#include <set>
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

// Exception text from libray_api can carry bytes of a freed buffer once an actor has died. Keep
// the message readable in the log instead of echoing raw bytes.
std::string printable(const std::string& text) {
    std::string out;
    for (const char c : text) {
        const unsigned char u = static_cast<unsigned char>(c);
        out.push_back((u >= 0x20 && u < 0x7f) || c == '\n' ? c : '?');
    }
    return out;
}

bool has_prefix(const std::string& text, const std::string& prefix) {
    return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

// The retry knobs each actor gets at construction, as the actor-pool path builds them.
std::string retry_config_for(const StagePlan& plan, const PipelineOptions& options) {
    return std::string("{\"num_setup_attempts\":") + std::to_string(stage_num_setup_attempts(plan, options)) +
           ",\"num_run_attempts\":" + std::to_string(stage_num_run_attempts(plan, options)) +
           ",\"ignore_failures\":" + (stage_ignore_failures(plan, options) ? "true" : "false") +
           ",\"reset_workers_on_failure\":" +
           (stage_reset_workers_on_failure(plan, options) ? "true" : "false") + "}";
}

// The streaming loop feeds a barrier stage in one task only once the whole input has arrived, and it cannot
// count those samples up front. Any count the queue cannot reach before the upstream stage finishes works.
constexpr long long kBarrierBatchSize = 1LL << 40;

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
    if (!options_.execution_mode.empty()) {
        // --execution-mode wins over the executor config's execution_mode (same key, same names).
        options_.pipeline.execution_mode = execution_mode_from_name(options_.execution_mode);
    }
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

// A barrier stage (StagePlan::barrier, ProcessingStage::is_barrier) needs its whole input at once. The
// driver merges the upstream batches in input order, runs the stage's process_data once on the merged
// batch, and emits one batch. Empty upstream batches are skipped: a per-row stage that dropped every
// record of its input emits an empty output, which carries no records and no columns. No actor pool is
// started for a barrier, so its num_workers/batch_size do not apply.
std::vector<std::string> run_barrier(const StagePlan& plan, const std::vector<std::string>& batches,
                                     StageRunStats* stats) {
    stats->name = plan.name;
    stats->batches_in = static_cast<long long>(batches.size());
    DocumentBatch merged;
    for (const auto& batch : batches) {
        stats->records_in += count_jsonl_records(batch);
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
    const DocumentBatch out = stage->process_data(std::move(merged));
    std::ostringstream text;
    write_jsonl(out, text);
    stats->batches_out = 1;
    stats->records_out = count_jsonl_records(text.str());
    return {text.str()};
}

namespace {

// One sub-batch submitted to a stage's actor pool and not yet collected.
// How many times a batch whose actor died is resubmitted to the replacement actor before it counts
// as a failed batch.
constexpr int kMaxActorRetries = 2;

struct InFlight {
    std::size_t seq;
    std::size_t slot;
    std::size_t partition;
    ray::ObjectRef<std::string> ref;
    // Copy of the batch, kept so it can be resubmitted if its actor dies.
    std::string text;
};

// Run state of one stage. The stage receives its input as sub-batches (each input item split by
// batch_size, numbered in arrival order), queues them in `pending` until an actor slot is free, and
// hands its outputs to the next stage strictly in sequence order. Output order is therefore the
// input order whatever order the actors finish in.
struct StageRun {
    StagePlan plan;
    bool barrier = false;
    StageRunStats stats;
    long long slots = 1;
    bool ignore_failures = false;
    std::string retry_config_json;
    bool has_runtime_env = false;
    ray::RuntimeEnv runtime_env;
    std::vector<ray::ActorHandle<StageActor>> actors;
    std::vector<long long> generation;
    std::vector<bool> restart_needed;
    bool actors_created = false;
    bool has_started = false;
    std::chrono::steady_clock::time_point started_at;
    std::chrono::steady_clock::time_point finished_at;
    // (seq, partition index, sub-batch text)
    std::deque<std::tuple<std::size_t, std::size_t, std::string>> pending;
    std::deque<InFlight> in_flight;
    std::map<std::size_t, int> retries;
    std::vector<bool> actor_lost;
    std::map<std::size_t, std::pair<std::size_t, std::string>> done;
    std::vector<std::pair<std::size_t, std::string>> barrier_input;
    std::size_t next_seq = 0;
    std::size_t next_emit = 0;
    long long failures = 0;
    bool input_closed = false;
    bool barrier_done = false;
    bool finished = false;
    // Per-partition progress for the driver's completion callback: active sub-batches of each partition
    // and whether any of its calls failed (ignore_failures).
    std::vector<long long> partition_active;
    std::vector<bool> partition_failed;
};

}  // namespace

namespace {

// The text of one partition: its files, concatenated in path order (the batch of FilePartitioningStage /
// JsonlReaderStage). Throws std::invalid_argument for a file that cannot be read, as the driver's reader did.
std::string read_partition_text(const std::vector<std::string>& files) {
    std::string text;
    for (const std::string& path : files) {
        std::ifstream in(path.c_str(), std::ios::binary);
        if (!in) {
            throw std::invalid_argument("cannot read input file: " + path);
        }
        std::ostringstream buffer;
        buffer << in.rdbuf();
        text += buffer.str();
    }
    return text;
}

}  // namespace

std::vector<std::string> RayExecutor::run_pipeline(const std::vector<StagePlan>& plans,
                                                   const std::vector<std::vector<std::string>>& partitions,
                                                   std::vector<StageRunStats>* stats,
                                                   const BatchDoneCallback& on_batch_done) {
    if (plans.empty()) {
        throw std::invalid_argument("pipeline has no stages");
    }
    if (!initialized_) {
        throw std::logic_error("RayExecutor::run_pipeline called before init()");
    }
    if (pipeline_.execution_mode == ExecutionMode::kServing) {
        // Upstream's SERVING run takes its inputs from the serving queues, which a batch list does not provide.
        throw std::invalid_argument("execution_mode serving takes its inputs from a serving queue: use run_serving");
    }
    if (on_batch_done) {
        for (const StagePlan& plan : plans) {
            if (plan.barrier) {
                throw std::invalid_argument(plan.name + " is a barrier stage: its output is not attributable to one "
                                            "batch, so batches cannot be reported as they complete");
            }
        }
    }
    if (options_.execution_path == RayExecutionPath::kStreamingLoop) {
        return run_pipeline_loop(plans, partitions, stats, nullptr, on_batch_done);
    }
    // The actor-pool path takes its batches up front (it has no lazy input).
    std::vector<std::string> batches;
    batches.reserve(partitions.size());
    for (const auto& partition : partitions) {
        batches.push_back(read_partition_text(partition));
    }
    // STREAMING: a stage runs as soon as it has input, so stage s+1 works on finished batches while
    // stage s is still producing later ones. BATCH (Xenna's batch mode): a stage starts only after
    // the stage before it has finished completely.
    const auto run_start = std::chrono::steady_clock::now();
    auto last_progress = run_start;
    const auto stall_timeout = std::chrono::duration<double>(options_.stall_timeout_s);
    for (const StagePlan& plan : plans) {
        if (plan.resources.is_spmd) {
            // The pools executor has no SPMD rendezvous or per-GPU ranks: it would run the stage as a plain GPU stage.
            throw std::invalid_argument(plan.name + " is an SPMD stage, which runs on the loop executor only "
                                        "(the default; drop --executor pools)");
        }
    }
    for (const StagePlan& plan : plans) {
        if (!plan.barrier && plan.resources.gpus > 0 && options_.cluster_gpus <= 0) {
            throw std::invalid_argument(plan.name + " requests " + py_float_repr(plan.resources.gpus) +
                                        " GPUs per worker but --cluster-gpus is not set; declare the GPUs "
                                        "the cluster offers so placement can be checked before the run");
        }
    }
    if (options_.cluster_cpus > 0 || options_.cluster_gpus > 0) {
        for (const StagePlan& plan : plans) {
            if (plan.barrier) {
                continue;
            }
            const double need = static_cast<double>(plan.num_workers) * plan.resources.cpus;
            const double gpu_need = static_cast<double>(plan.num_workers) * plan.resources.gpus;
            if (options_.cluster_gpus > 0 && gpu_need > options_.cluster_gpus) {
                throw std::invalid_argument(plan.name + " needs " + py_float_repr(gpu_need) + " GPUs (" +
                                            std::to_string(plan.num_workers) + " workers x " +
                                            py_float_repr(plan.resources.gpus) + " each) but --cluster-gpus is " +
                                            py_float_repr(options_.cluster_gpus));
            }
            if (options_.cluster_cpus > 0 && need > options_.cluster_cpus) {
                throw std::invalid_argument(plan.name + " needs " + py_float_repr(need) + " CPUs (" +
                                            std::to_string(plan.num_workers) + " workers x " +
                                            py_float_repr(plan.resources.cpus) + " each) but --cluster-cpus is " +
                                            py_float_repr(options_.cluster_cpus));
            }
        }
    }
    const bool streaming = pipeline_.execution_mode != ExecutionMode::kBatch;
    if (options_.verbose) {
        std::cerr << "curator-ray-api: execution mode " << (streaming ? "STREAMING" : "BATCH")
                  << (streaming ? " (stages overlap, output kept in input order)"
                                : " (each stage starts after the previous one finishes)")
                  << "\n";
    }
    const std::size_t window = std::max<std::size_t>(1, options_.max_in_flight_per_stage);
    std::vector<StageRun> runs(plans.size());
    std::vector<std::string> final_outputs;

    // Actor creation for one slot. The generation suffix keeps a replacement's name distinct from
    // the actor it replaces, which Ray may not have released yet.
    const auto create_actor = [&](StageRun& run, std::size_t slot) {
        auto creator = ray::Actor(StageActor::FactoryCreate);
        creator.SetName(run.plan.name + "-" + std::to_string(slot) + "-g" +
                        std::to_string(run.generation[slot]))
            .SetMaxRestarts(0);
        if (run.slots > 1) {
            creator.SetMaxConcurrency(static_cast<int>(run.slots));
        }
        // The stage's Resources are the actor options, like the upstream stage spec.
        creator.SetResource("CPU", run.plan.resources.cpus);
        if (run.plan.resources.gpus > 0) {
            creator.SetResource("GPU", run.plan.resources.gpus);
        }
        if (run.has_runtime_env) {
            creator.SetRuntimeEnv(run.runtime_env);
        }
        return creator.Remote(run.plan.class_name, run.plan.config_json, run.retry_config_json);
    };

    for (std::size_t s = 0; s < plans.size(); ++s) {
        StageRun& run = runs[s];
        run.plan = plans[s];
        run.stats.name = plans[s].name;
        run.stats.num_workers = plans[s].num_workers;
        run.barrier = plans[s].barrier;
        if (run.barrier) {
            continue;
        }
        if (plans[s].num_workers < 1) {
            throw std::invalid_argument(plans[s].name + ": stage has no workers");
        }
        run.slots = stage_slots_per_actor(plans[s], pipeline_);
        run.ignore_failures = stage_ignore_failures(plans[s], pipeline_);
        // Retry knobs every actor of this stage gets at construction (ray_api/stage_actor.h).
        run.retry_config_json =
            std::string("{\"num_setup_attempts\":") +
            std::to_string(stage_num_setup_attempts(plans[s], pipeline_)) +
            ",\"num_run_attempts\":" + std::to_string(stage_num_run_attempts(plans[s], pipeline_)) +
            ",\"ignore_failures\":" + (run.ignore_failures ? "true" : "false") +
            ",\"reset_workers_on_failure\":" +
            (stage_reset_workers_on_failure(plans[s], pipeline_) ? "true" : "false") + "}";
        run.has_runtime_env = actor_runtime_env(env_, plans[s].runtime_env_json, &run.runtime_env);
    }

    // A stage's actor pool is created when the stage first has work and killed when it finishes.
    // Creating every pool up front deadlocks once the pools together ask for more CPU than the
    // cluster has: a downstream pool would wait for resources that only an upstream pool, still
    // running, holds.
    const auto ensure_actors = [&](StageRun& run) {
        if (run.actors_created || run.barrier) {
            return;
        }
        run.generation.assign(static_cast<std::size_t>(run.plan.num_workers), 0);
        run.restart_needed.assign(static_cast<std::size_t>(run.plan.num_workers), false);
        run.actor_lost.assign(static_cast<std::size_t>(run.plan.num_workers), false);
        for (long long index = 0; index < run.plan.num_workers; ++index) {
            run.actors.push_back(create_actor(run, static_cast<std::size_t>(index)));
        }
        run.actors_created = true;
    };

    const auto kill_all = [&]() {
        for (StageRun& run : runs) {
            for (auto& actor : run.actors) {
                actor.Kill();
            }
        }
    };

    // Per-partition progress for the driver's completion callback (on_batch_done): a partition is
    // reported once none of its sub-batches is left in any stage, with its final outputs in order.
    std::vector<long long> partition_active(partitions.size(), 0);
    std::vector<bool> partition_failed(partitions.size(), false);
    std::vector<std::vector<std::string>> partition_outputs(partitions.size());
    std::vector<bool> partition_reported(partitions.size(), false);

    // An item arriving at stage s for `partition`: counted as one input batch, split into sub-batches
    // for an actor stage, or kept whole for the barrier.
    const auto accept = [&](std::size_t s, const std::string& item, std::size_t partition) {
        StageRun& run = runs[s];
        run.stats.batches_in += 1;
        run.stats.records_in += count_jsonl_records(item);
        if (run.barrier) {
            run.barrier_input.emplace_back(partition, item);
            partition_active[partition] += 1;
            return;
        }
        for (auto& sub : split_jsonl_batches(item, run.plan.batch_size)) {
            run.pending.emplace_back(run.next_seq++, partition, std::move(sub));
            partition_active[partition] += 1;
        }
    };

    // One output of stage s, in sequence order: counted for the stage, then passed downstream. The
    // stage s sub-batch that produced it is consumed here.
    const auto deliver = [&](std::size_t s, std::size_t partition, std::string text) {
        StageRun& run = runs[s];
        run.stats.batches_out += 1;
        run.stats.records_out += count_jsonl_records(text);
        partition_active[partition] -= 1;
        if (s + 1 < runs.size()) {
            accept(s + 1, text, partition);
        } else if (on_batch_done) {
            partition_outputs[partition].push_back(std::move(text));
            if (partition_active[partition] == 0 && !partition_reported[partition]) {
                partition_reported[partition] = true;
                on_batch_done(partition, partition_outputs[partition], !partition_failed[partition]);
            }
        } else {
            final_outputs.push_back(std::move(text));
        }
    };

    // Hands over every output that is next in sequence order.
    const auto flush = [&](std::size_t s) {
        StageRun& run = runs[s];
        while (true) {
            const auto it = run.done.find(run.next_emit);
            if (it == run.done.end()) {
                break;
            }
            const std::size_t partition = it->second.first;
            std::string text = std::move(it->second.second);
            run.done.erase(it);
            ++run.next_emit;
            deliver(s, partition, std::move(text));
        }
    };

    // Collects one finished sub-batch. A failed sub-batch contributes an empty output, as before.
    // Waits until one sub-batch's result is ready, bounded by the stall timeout. Get() without this
    // would block forever on a batch whose actor died, and the stall check in the main loop does not
    // run while drain() is blocked here.
    const auto stalled = [&]() {
        return std::chrono::steady_clock::now() - last_progress > stall_timeout;
    };
    // False when no result arrived within the stall timeout: the caller treats that batch as lost.
    const auto await_ready = [&](const ray::ObjectRef<std::string>& ref) {
        while (ray::Wait(std::vector<ray::ObjectRef<std::string>>{ref}, 1, 500).ready.empty()) {
            if (stalled()) {
                return false;
            }
        }
        last_progress = std::chrono::steady_clock::now();
        return true;
    };

    // The actor of this sub-batch is gone. Its slot is replaced before the next submission, and every
    // batch that was in flight on that slot is resubmitted to the replacement, up to kMaxActorRetries
    // times per batch. After that the batch counts as failed.
    const auto lost = [&](std::size_t s, InFlight& item, const std::string& reason) {
        StageRun& run = runs[s];
        run.actor_lost[item.slot] = true;
        run.restart_needed[item.slot] = true;
        const int used = run.retries[item.seq];
        if (used < kMaxActorRetries) {
            run.retries[item.seq] = used + 1;
            std::cerr << "curator-ray-api: " << run.plan.name << " batch " << item.seq
                      << " lost its actor (" << reason << "), resubmitting (attempt " << used + 2
                      << ")\n";
            run.pending.emplace_front(item.seq, item.partition, item.text);
            return;
        }
        ++run.failures;
        std::cerr << "curator-ray-api: " << run.plan.name << " batch " << item.seq
                  << " lost its actor (" << reason << ") with no retries left\n";
        partition_failed[item.partition] = true;
        run.done[item.seq] = std::make_pair(item.partition, std::string());
    };

    const auto resolve = [&](std::size_t s, InFlight& item) {
        StageRun& run = runs[s];
        std::string result;
        try {
            std::shared_ptr<std::string> value = item.ref.Get();
            if (value) {
                result = *value;
            }
        } catch (const std::exception& error) {
            lost(s, item, printable(error.what()));
            return;
        }
        std::string text;
        if (has_prefix(result, "OK\n")) {
            text = result.substr(3);
        } else if (has_prefix(result, "ERRRESTART\n")) {
            // StageSpec.reset_workers_on_failure under ignore_failures: drop the batch like any other
            // ignored failure and flag this actor's slot for replacement (cosmos_xenna's actor pool
            // deletes the worker group on this signal).
            ++run.failures;
            partition_failed[item.partition] = true;
            std::cerr << "curator-ray-api: " << run.plan.name << " batch " << item.seq
                      << " failed, restarting worker: " << result.substr(11) << "\n";
            run.restart_needed[item.slot] = true;
        } else if (has_prefix(result, "ERR\n")) {
            ++run.failures;
            partition_failed[item.partition] = true;
            std::cerr << "curator-ray-api: " << run.plan.name << " batch " << item.seq
                      << " failed: " << result.substr(4) << "\n";
        } else {
            ++run.failures;
            partition_failed[item.partition] = true;
            std::cerr << "curator-ray-api: " << run.plan.name << " batch " << item.seq
                      << " returned an unexpected result (" << result.size()
                      << " bytes): " << result.substr(0, 200) << "\n";
        }
        run.done[item.seq] = std::make_pair(item.partition, std::move(text));
    };

    // Waits for every sub-batch of stage s, then replaces the actors flagged by ERRRESTART. Only this
    // stage is drained: other stages keep running. Round-robin assignment means another submitted
    // batch may be running on the actor being replaced, so the stage is drained first.
    const auto drain = [&](std::size_t s) {
        StageRun& run = runs[s];
        while (!run.in_flight.empty()) {
            InFlight item = std::move(run.in_flight.front());
            run.in_flight.pop_front();
            if (run.actor_lost[item.slot]) {
                lost(s, item, "its actor is gone");
                continue;
            }
            if (!await_ready(item.ref)) {
                lost(s, item, "no result within the stall timeout");
                continue;
            }
            resolve(s, item);
        }
        for (std::size_t slot = 0; slot < run.actors.size(); ++slot) {
            if (!run.restart_needed[slot]) {
                continue;
            }
            run.actors[slot].Kill();
            ++run.generation[slot];
            run.actors[slot] = create_actor(run, slot);
            run.restart_needed[slot] = false;
            run.actor_lost[slot] = false;
        }
    };

    // Submits queued sub-batches of stage s while its window has room.
    const auto submit_ready = [&](std::size_t s) {
        StageRun& run = runs[s];
        if (run.barrier || (!streaming && !run.input_closed)) {
            return false;
        }
        bool submitted = false;
        while (!run.pending.empty() && run.in_flight.size() < window) {
            ensure_actors(run);
            if (std::find(run.restart_needed.begin(), run.restart_needed.end(), true) !=
                run.restart_needed.end()) {
                drain(s);
            }
            std::tuple<std::size_t, std::size_t, std::string> item = std::move(run.pending.front());
            run.pending.pop_front();
            const std::size_t seq = std::get<0>(item);
            const std::size_t partition = std::get<1>(item);
            const std::size_t slot = seq % run.actors.size();
            std::string text = std::move(std::get<2>(item));
            std::string copy = text;
            run.in_flight.push_back(InFlight{
                seq, slot, partition,
                run.actors[slot].Task(&StageActor::ProcessBatch).Remote(std::move(text)),
                std::move(copy)});
            if (!run.has_started) {
                run.has_started = true;
                run.started_at = std::chrono::steady_clock::now();
            }
            submitted = true;
        }
        return submitted;
    };

    // The barrier runs once its whole input has arrived (run_barrier, driver side).
    const auto execute_barrier = [&](std::size_t s) {
        StageRun& run = runs[s];
        run.barrier_done = true;
        StageRunStats scratch;
        std::vector<std::string> texts;
        texts.reserve(run.barrier_input.size());
        const std::size_t partition = run.barrier_input.empty() ? 0 : run.barrier_input.front().first;
        for (const auto& item : run.barrier_input) {
            texts.push_back(item.second);
        }
        const std::vector<std::string> out = run_barrier(run.plan, texts, &scratch);
        run.barrier_input.clear();
        deliver(s, partition, out.front());
    };

    const auto finish_stage = [&](std::size_t s) {
        StageRun& run = runs[s];
        run.finished_at = std::chrono::steady_clock::now();
        for (auto& actor : run.actors) {
            actor.Kill();
        }
        run.actors.clear();
        run.finished = true;
        if (s + 1 < runs.size()) {
            runs[s + 1].input_closed = true;
        }
    };

    // Blocks until at least one in-flight sub-batch of any stage is ready, then collects those.
    const auto wait_for_any = [&]() {
        std::vector<ray::ObjectRef<std::string>> refs;
        for (const StageRun& run : runs) {
            for (const InFlight& item : run.in_flight) {
                refs.push_back(item.ref);
            }
        }
        if (refs.empty()) {
            return;
        }
        const auto ready = ray::Wait(refs, 1, 1000).ready;
        std::set<std::string> ready_ids;
        for (const auto& ref : ready) {
            ready_ids.insert(ref.ID());
        }
        if (!ready_ids.empty()) {
            last_progress = std::chrono::steady_clock::now();
        }
        for (std::size_t s = 0; s < runs.size(); ++s) {
            StageRun& run = runs[s];
            std::deque<InFlight> remaining;
            while (!run.in_flight.empty()) {
                InFlight item = std::move(run.in_flight.front());
                run.in_flight.pop_front();
                if (ready_ids.count(item.ref.ID()) > 0) {
                    resolve(s, item);
                } else if (run.actor_lost[item.slot]) {
                    lost(s, item, "its actor is gone");
                } else {
                    remaining.push_back(std::move(item));
                }
            }
            run.in_flight.swap(remaining);
        }
    };

    // No batch finished within the stall timeout. Ray does not report a dead actor's pending refs, so
    // every batch still in flight is treated as lost: its slot's actor is replaced and the batch is
    // resubmitted, within kMaxActorRetries per batch. Retries are bounded, so this terminates.
    const auto recover_stall = [&]() {
        std::cerr << "curator-ray-api: no batch finished for " << py_float_repr(options_.stall_timeout_s)
                  << " s with work in flight; treating those batches' actors as lost\n";
        for (std::size_t s = 0; s < runs.size(); ++s) {
            StageRun& run = runs[s];
            while (!run.in_flight.empty()) {
                InFlight item = std::move(run.in_flight.front());
                run.in_flight.pop_front();
                lost(s, item, "no result within the stall timeout");
            }
        }
        last_progress = std::chrono::steady_clock::now();
    };

    try {
        for (std::size_t i = 0; i < batches.size(); ++i) {
            accept(0, batches[i], i);
        }
        runs[0].input_closed = true;
        while (true) {
            bool all_finished = true;
            bool changed = false;
            for (std::size_t s = 0; s < runs.size(); ++s) {
                StageRun& run = runs[s];
                if (run.finished) {
                    continue;
                }
                all_finished = false;
                if (run.barrier) {
                    if (run.input_closed && !run.barrier_done) {
                        execute_barrier(s);
                        changed = true;
                    }
                } else {
                    changed = submit_ready(s) || changed;
                }
                flush(s);
                if (run.input_closed && run.pending.empty() && run.in_flight.empty() &&
                    run.done.empty() && (!run.barrier || run.barrier_done)) {
                    finish_stage(s);
                    changed = true;
                }
            }
            if (all_finished) {
                break;
            }
            bool any_in_flight = false;
            for (const StageRun& run : runs) {
                any_in_flight = any_in_flight || !run.in_flight.empty();
            }
            if (any_in_flight) {
                wait_for_any();
                if (stalled()) {
                    recover_stall();
                }
            } else if (!changed) {
                throw std::logic_error("pipeline stalled: no work in flight and no stage can advance");
            }
        }
    } catch (...) {
        kill_all();
        throw;
    }
    kill_all();

    if (on_batch_done) {
        // A partition whose records were all filtered out has no final output; it is still reported.
        for (std::size_t partition = 0; partition < partitions.size(); ++partition) {
            if (!partition_reported[partition] && partition_active[partition] == 0) {
                partition_reported[partition] = true;
                on_batch_done(partition, partition_outputs[partition], !partition_failed[partition]);
            }
        }
    }

    for (const StageRun& run : runs) {
        if (run.failures != 0 && !run.ignore_failures) {
            throw std::runtime_error(run.plan.name + ": " + std::to_string(run.failures) + "/" +
                                     std::to_string(run.next_seq) + " batches failed");
        }
    }
    const auto secs = [&](std::chrono::steady_clock::time_point tp) {
        return std::chrono::duration<double>(tp - run_start).count();
    };
    std::vector<StageRunStats> collected;
    collected.reserve(runs.size());
    for (std::size_t s = 0; s < runs.size(); ++s) {
        StageRun& run = runs[s];
        if (run.failures != 0) {
            run.stats.failures = run.failures;
        }
        collected.push_back(run.stats);
        if (options_.verbose) {
            const StageRunStats& done = run.stats;
            std::cerr << "curator-ray-api: stage " << s << " " << done.name << " (";
            if (run.barrier) {
                std::cerr << "driver barrier";
            } else {
                std::cerr << done.num_workers << " workers";
            }
            std::cerr << ") " << done.batches_in << " -> " << done.batches_out << " batches, "
                      << done.records_in << " -> " << done.records_out << " records\n";
            if (run.has_started) {
                std::cerr << "curator-ray-api: stage " << s << " " << done.name << " active "
                          << secs(run.started_at) << "s-" << secs(run.finished_at) << "s\n";
            }
        }
    }
    if (stats != nullptr) {
        *stats = std::move(collected);
    }
    return final_outputs;
}

namespace {

namespace serving_streaming = cosmos_xenna::pipelines::streaming;

// The loop's source (ServingQueues.source) over the executor's ServingIo. An input is put into the runtime as a sample
// keyed by its number, and the loop gets the sample's handle as the task the source returned (streaming.py line 701).
//
// The stop item. Upstream ends the loop as soon as it polls a None task (lines 703-705), and does not wait for the
// inputs it has taken. A producer that puts STOP in the same listing as an input would therefore lose that input. So
// the adapter takes the stop item from io when it is polled, but reports it to the loop only once the loop is
// quiescent: the round hook saw every queue and pool empty, so nothing taken from io is still in flight. Until then the
// poll reports an empty source, and the loop keeps running.
class ServingIoSource : public serving_streaming::ServingSource {
public:
    ServingIoSource(ServingIo& io, RayActorRuntime& runtime, const bool& quiescent)
        : io_(io), runtime_(runtime), quiescent_(quiescent), next_index_(0), stop_taken_(false) {}

    serving_streaming::ServingGet try_get(serving_streaming::ObjectHandle* item) override {
        if (!stop_taken_) {
            std::string text;
            const ServingInput input = io_.next_input(&text);
            if (input == ServingInput::kEmpty) {
                return serving_streaming::ServingGet::kEmpty;
            }
            if (input == ServingInput::kItem) {
                *item = runtime_.put_sample(std::vector<std::size_t>(1, next_index_), std::move(text));
                ++next_index_;
                return serving_streaming::ServingGet::kItem;
            }
            stop_taken_ = true;
        }
        return quiescent_ ? serving_streaming::ServingGet::kStop : serving_streaming::ServingGet::kEmpty;
    }

private:
    ServingIo& io_;
    RayActorRuntime& runtime_;
    const bool& quiescent_;
    std::size_t next_index_;
    bool stop_taken_;
};

// The loop's sink (ServingQueues.sink) over the executor's ServingIo. The loop hands over the reference of a result;
// the text is read from the runtime. RayActorRuntime keys output chunk j of sample k as k + {j}, and a serving input is
// one chunk per stage, so the key of a result of an n-stage pipeline is {input index, 0, ..., 0} with n zeros.
class ServingIoSink : public serving_streaming::ServingSink {
public:
    ServingIoSink(ServingIo& io, RayActorRuntime& runtime, std::size_t stages)
        : io_(io), runtime_(runtime), stages_(stages) {}

    void put(serving_streaming::ObjectHandle data_ref) override {
        const std::vector<std::size_t>& key = runtime_.sample_key(data_ref);
        bool whole = key.size() == stages_ + 1;
        for (std::size_t i = 1; whole && i < key.size(); ++i) {
            whole = key[i] == 0;
        }
        if (!whole) {
            throw std::logic_error("serving result is not the output of a whole-input call");
        }
        io_.put_result(key[0], runtime_.sample_text(data_ref));
    }

private:
    ServingIo& io_;
    RayActorRuntime& runtime_;
    std::size_t stages_;
};

}  // namespace

void RayExecutor::run_serving(const std::vector<StagePlan>& plans, ServingIo& io, std::vector<StageRunStats>* stats) {
    if (plans.empty()) {
        throw std::invalid_argument("pipeline has no stages");
    }
    if (!initialized_) {
        throw std::logic_error("RayExecutor::run_serving called before init()");
    }
    if (pipeline_.execution_mode != ExecutionMode::kServing) {
        throw std::invalid_argument("run_serving needs execution_mode serving (got another mode)");
    }
    if (options_.execution_path != RayExecutionPath::kStreamingLoop) {
        throw std::invalid_argument("execution_mode serving runs on the loop executor; --executor pools cannot serve");
    }
    run_pipeline_loop(plans, std::vector<std::vector<std::string>>(), stats, &io, BatchDoneCallback());
}

// The kStreamingLoop path. The ported cosmos-xenna run_pipeline schedules one pool per stage: the STREAMING loop
// (streaming_loop.h) when execution_mode is streaming, the BATCH loop (batch.h) when it is batch, and the SERVING loop
// (streaming_loop.h, serving queues) when it is serving. Each stage is a pool
// with a fixed num_workers, one actor per worker; the autoscaler sizes the pools (STREAMING and SERVING), and
// RayActorRuntime makes the Ray calls. The pool's tasks are single samples and each sample is cut into batch_size chunks
// inside process_data, the same cut the actor-pool path makes; a SERVING input is not cut (one call per stage). Outputs
// are ordered by their input key, so the result is in input order whatever order the loop finishes them in.
std::vector<std::string> RayExecutor::run_pipeline_loop(const std::vector<StagePlan>& plans,
                                                        const std::vector<std::vector<std::string>>& partitions,
                                                        std::vector<StageRunStats>* stats, ServingIo* serving_io,
                                                        const BatchDoneCallback& on_batch_done) {
    namespace streaming = cosmos_xenna::pipelines::streaming;
    namespace batch = cosmos_xenna::pipelines::batch;
    namespace private_ = cosmos_xenna::pipelines::private_;
    namespace scheduling = cosmos_xenna::scheduling;
    const bool serving = serving_io != nullptr;
    const bool batch_mode = !serving && pipeline_.execution_mode == ExecutionMode::kBatch;
    if (serving && pipeline_.execution_mode != ExecutionMode::kServing) {
        throw std::logic_error("run_pipeline_loop: a serving io needs execution_mode serving");
    }
    if (options_.verbose) {
        std::cerr << "curator-ray-api: loop execution mode " << (serving ? "SERVING" : batch_mode ? "BATCH" : "STREAMING")
                  << "\n";
    }
    // With cluster_nodes the scheduler's nodes are the cluster's Ray nodes and every actor is pinned to its node
    // (RayActorRuntime). Without them the nodes are virtual, actors are not pinned, and a GPU stage would get GPU indices
    // of nodes it may not run on: such a run is refused before it starts.
    const bool real_nodes = !options_.cluster_nodes.empty();
    for (const StagePlan& plan : plans) {
        if (serving && plan.barrier) {
            throw std::invalid_argument(plan.name + " is a barrier stage: a serving run has no whole input to merge");
        }
        if (!real_nodes && (plan.resources.gpus > 0 || plan.resources.is_spmd)) {
            // An SPMD stage is refused for the same reason: its rendezvous and the ranks of its actors name the nodes.
            throw std::invalid_argument(
                plan.name + (plan.resources.is_spmd ? " is an SPMD stage" : " needs GPUs") +
                ", but the loop's nodes are virtual (--num-nodes, --cluster-cpus or --cluster-gpus was given), so its "
                "actors cannot be pinned to the nodes their GPUs are on" +
                (plan.resources.is_spmd ? " and its rendezvous cannot name a node" : "") +
                ": run without those options, so the loop reads the cluster's real nodes from the dashboard, or use "
                "--executor pools for a non-SPMD stage");
        }
    }
    if (options_.cluster_cpus <= 0 && !real_nodes) {
        throw std::invalid_argument(
            "the loop needs the cluster's CPUs to size the pools: set cluster_cpus (--cluster-cpus, or let the driver "
            "read them from the dashboard)");
    }

    // The scheduler's config (the upstream PipelineConfig fields the loop reads).
    private_::PipelineConfig config;
    config.execution_mode = serving   ? private_::ExecutionMode::kServing
                            : batch_mode ? private_::ExecutionMode::kBatch
                                         : private_::ExecutionMode::kStreaming;
    config.ignore_failures = pipeline_.ignore_failures;
    config.return_last_stage_outputs = true;
    config.cpu_allocation_percentage = pipeline_.cpu_allocation_percentage;
    if (!batch_mode) {
        // mode_specific is the STREAMING block; the BATCH loop does not read it (batch.py).
        config.has_mode_specific = true;
        config.mode_specific.autoscale_interval_s = pipeline_.autoscale_interval_s;
    }

    streaming::AutoscalerPipelineSpec pipeline_spec;
    pipeline_spec.config = config;
    std::vector<RayStageActorSpec> actor_specs;
    for (std::size_t s = 0; s < plans.size(); ++s) {
        const StagePlan& plan = plans[s];
        // A barrier runs as one actor (it takes the whole input in one call), whatever its num_workers.
        const long long workers = plan.barrier ? 1 : plan.num_workers;
        if (workers < 1) {
            throw std::invalid_argument(plan.name + ": stage has no workers");
        }
        const long long slots = plan.barrier ? 1 : stage_slots_per_actor(plan, pipeline_);
        const double cpus = (!plan.barrier && options_.worker_cpus > 0) ? options_.worker_cpus : plan.resources.cpus;
        const long long batch_size = plan.barrier ? kBarrierBatchSize : 1;
        // A non-barrier stage call takes N upstream outputs, N = the stage's batch_size (upstream
        // stage_batch_size: a task is that many refs). A serving input is one call per stage (one ref).
        const long long stage_batch_size = plan.barrier ? batch_size : serving ? 1 : plan.batch_size;
        if (!plan.barrier && !serving && plan.batch_size > StageActor::kMaxBatchArity) {
            throw std::invalid_argument(
                plan.name + ": batch_size " + std::to_string(plan.batch_size) + " exceeds the Ray C++ API limit of " +
                std::to_string(StageActor::kMaxBatchArity) +
                " ObjectRef arguments per call (a stage call takes its batch_size upstream outputs as refs)");
        }

        streaming::PipelineStageSpec stage;
        stage.spec.stage_class_name = plan.class_name;
        stage.spec.has_num_workers = true;
        stage.spec.num_workers = workers;
        stage.spec.has_slots_per_actor = true;
        stage.spec.slots_per_actor = slots;
        stage.spec.has_num_setup_attempts_python = true;
        stage.spec.num_setup_attempts_python = stage_num_setup_attempts(plan, pipeline_);
        stage.spec.has_num_run_attempts_python = true;
        stage.spec.num_run_attempts_python = stage_num_run_attempts(plan, pipeline_);
        stage.spec.has_ignore_failures = true;
        stage.spec.ignore_failures = stage_ignore_failures(plan, pipeline_);
        stage.spec.has_reset_workers_on_failure = true;
        stage.spec.reset_workers_on_failure = stage_reset_workers_on_failure(plan, pipeline_);
        stage.spec.has_worker_max_lifetime_m = true;
        stage.spec.worker_max_lifetime_m = stage_worker_max_lifetime_m(plan, pipeline_);
        stage.spec.has_worker_restart_interval_m = true;
        stage.spec.worker_restart_interval_m = stage_worker_restart_interval_m(plan, pipeline_);
        stage.spec.has_max_setup_failure_percentage = plan.has_max_setup_failure_percentage;
        stage.spec.max_setup_failure_percentage = stage_max_setup_failure_percentage(plan, pipeline_);
        stage.stage_batch_size = static_cast<std::size_t>(stage_batch_size);
        stage.required_resources = scheduling::Resources(
            static_cast<float>(cpus), static_cast<float>(plan.resources.gpus), plan.resources.is_spmd);
        pipeline_spec.stages.push_back(stage);

        RayStageActorSpec actor;
        actor.pool_name = private_::make_actor_pool_stage_params(config, stage.spec, static_cast<long long>(s),
                                                                 plan.resources.gpus, batch_size)
                              .name;
        actor.class_name = plan.class_name;
        actor.config_json = plan.config_json;
        actor.retry_config_json = retry_config_for(plan, pipeline_);
        actor.cpus = cpus;
        actor.gpus = plan.resources.gpus;
        // An SPMD stage: one actor per GPU of its worker groups, each with one GPU (ray_actor_runtime.h).
        actor.is_spmd = plan.resources.is_spmd;
        actor.has_runtime_env = actor_runtime_env(env_, plan.runtime_env_json, &actor.runtime_env);
        actor.max_concurrency = slots;
        actor.barrier = plan.barrier;
        actor.ignore_failures = stage_ignore_failures(plan, pipeline_);
        actor_specs.push_back(actor);
    }

    // The cluster as the scheduler sees it. With cluster_nodes (the real nodes, read from the dashboard) each node is named
    // by its Ray node id, so an allocation names a node its actors can be pinned to (actor_pool.py 716-727). Its CPUs
    // are its own, cut to an integer after cpu_allocation_percentage (upstream make_cluster_resources_for_ray_cluster),
    // and its GPUs are the hardware indices the dashboard reports, which CUDA_VISIBLE_DEVICES names.
    // Without them the nodes are virtual: the declared CPUs and GPUs split over node_count nodes named node-0..n-1, each
    // node with the same number of GPUs, indexed 0..n-1. Those GPUs are only used for allocation accounting (a GPU stage
    // is refused before the run, above).
    std::map<std::string, scheduling::NodeResources> node_map;
    if (real_nodes) {
        for (const ClusterNode& node : options_.cluster_nodes) {
            std::vector<scheduling::GpuResources> gpus;
            for (const int index : node.gpu_indices) {
                if (index < 0 || index > 255) {
                    throw std::invalid_argument("node " + node.node_id + " reports GPU index " + std::to_string(index) +
                                                ": GPU indices are one byte");
                }
                gpus.push_back(scheduling::GpuResources(static_cast<std::uint8_t>(index), scheduling::Uuid::new_v4(),
                                                        scheduling::FixedUtil::zero()));
            }
            const double node_cpus =
                static_cast<double>(static_cast<long long>(node.cpus * pipeline_.cpu_allocation_percentage));
            node_map.emplace(node.node_id, scheduling::NodeResources(scheduling::FixedUtil::from_num(0.0),
                                                                     scheduling::FixedUtil::from_num(node_cpus), gpus,
                                                                     node.node_id));
        }
    } else {
        const double per_node_cpus = options_.cluster_cpus / static_cast<double>(options_.node_count);
        const double node_cpus =
            static_cast<double>(static_cast<long long>(per_node_cpus * pipeline_.cpu_allocation_percentage));
        const double per_node_gpus = options_.cluster_gpus / static_cast<double>(options_.node_count);
        if (per_node_gpus != std::floor(per_node_gpus)) {
            throw std::invalid_argument("--cluster-gpus " + py_float_repr(options_.cluster_gpus) +
                                        " does not split evenly over " + std::to_string(options_.node_count) +
                                        " node(s)");
        }
        if (per_node_gpus > 256) {
            throw std::invalid_argument("more than 256 GPUs per node (GPU indices are one byte): raise --num-nodes");
        }
        for (long long n = 0; n < options_.node_count; ++n) {
            const std::string name = "node-" + std::to_string(n);
            std::vector<scheduling::GpuResources> gpus;
            for (long long g = 0; g < static_cast<long long>(per_node_gpus); ++g) {
                gpus.push_back(scheduling::GpuResources(static_cast<std::uint8_t>(g), scheduling::Uuid::new_v4(),
                                                        scheduling::FixedUtil::zero()));
            }
            node_map.emplace(name, scheduling::NodeResources(scheduling::FixedUtil::from_num(0.0),
                                                             scheduling::FixedUtil::from_num(node_cpus), gpus, name));
        }
    }
    if (options_.verbose) {
        if (real_nodes) {
            std::cerr << "curator-ray-api: loop nodes: " << options_.cluster_nodes.size()
                      << " real node(s) of the cluster, each actor pinned to its node\n";
        } else {
            std::cerr << "curator-ray-api: loop nodes: " << options_.node_count
                      << " virtual node(s), actors are not pinned\n";
        }
    }
    const scheduling::ClusterResources cluster(std::move(node_map));
    scheduling::WorkerAllocator allocator(cluster);

    if (options_.actor_death == ActorDeathPolicy::kRetry) {
        std::cerr << "curator-ray-api: non-upstream: retry on actor death (--actor-death retry): a call whose actor "
                     "died is resubmitted to a replacement actor (a bounded number of times per call)\n";
    }
    RayActorRuntime runtime(actor_specs, options_.stall_timeout_s, options_.actor_death,
                            real_nodes ? options_.cluster_nodes : std::vector<ClusterNode>());
    streaming::LoopPipelineSpec loop;
    loop.pipeline = pipeline_spec;
    // Upstream's input is one small task per partition (the file group), not its data: the text is read and put when
    // the first stage takes the partition (hooks.put / BatchHooks::put below, streaming.py 782). A serving run has no
    // partitions; its inputs come from io.
    if (serving_io == nullptr) {
        for (std::size_t i = 0; i < partitions.size(); ++i) {
            const std::vector<std::string> files = partitions[i];
            loop.input_data.push_back(runtime.register_input(std::vector<std::size_t>(1, i),
                                                             [files]() { return read_partition_text(files); }));
        }
    }
    const auto materialize = [&runtime](cosmos_xenna::ray_utils::ObjectHandle handle) {
        runtime.materialize_input(handle);
        return handle;
    };
    // A batch is reported once none of its samples is left in a stage that will consume it (RayActorRuntime::
    // root_finished). Each batch is reported once; the final pass after the loop catches batches that finished in the
    // last round, which the loop does not run its round hook for.
    std::vector<bool> reported(partitions.size(), false);
    const auto report_finished_batches = [&]() {
        if (!on_batch_done) {
            return;
        }
        for (std::size_t root = 0; root < partitions.size(); ++root) {
            if (reported[root] || !runtime.root_finished(root)) {
                continue;
            }
            reported[root] = true;
            std::vector<std::string> texts;
            for (cosmos_xenna::ray_utils::ObjectHandle handle : runtime.root_outputs(root)) {
                texts.push_back(runtime.sample_text(handle));
            }
            on_batch_done(root, texts, !runtime.root_failed(root));
        }
    };
    streaming::PipelineResult result;
    if (serving) {
        // The serving queues (upstream PipelineSpec.serving_queues, specs.py 463-469): the driver's inputs and results.
        // The round hook records whether the loop is quiescent (see ServingIoSource): nothing queued, nothing in a pool.
        bool quiescent = false;
        ServingIoSource source(*serving_io, runtime, quiescent);
        ServingIoSink sink(*serving_io, runtime, plans.size());
        streaming::ServingQueues queues;
        queues.source = &source;
        queues.sink = &sink;
        loop.serving_queues = &queues;
        streaming::LoopHooks hooks;
        hooks.put = materialize;
        hooks.on_round_end = [&quiescent](const streaming::RoundView& view) {
            bool idle = view.input_queue.size() == 0;
            for (const streaming::Queue& queue : view.queues) {
                idle = idle && queue.size() == 0;
            }
            for (const cosmos_xenna::ray_utils::ActorPool* pool : view.pools) {
                idle = idle && !pool->has_work_or_completed();
            }
            quiescent = idle;
        };
        streaming::PyRandom rng;
        result = streaming::run_pipeline(loop, cluster, allocator, runtime, rng, hooks);
    } else if (batch_mode) {
        // BATCH runs the stages one after another, so no batch finishes before the last stage starts: batches are
        // reported by the final pass below.
        batch::BatchPipelineSpec batch_spec;
        batch_spec.pipeline = loop.pipeline;
        batch_spec.input_data = loop.input_data;
        batch::BatchHooks batch_hooks;
        batch_hooks.put = materialize;
        result = batch::run_pipeline(batch_spec, cluster, allocator, runtime, batch_hooks);
    } else {
        streaming::PyRandom rng;
        streaming::LoopHooks hooks;
        hooks.put = materialize;
        hooks.on_round_end = [&report_finished_batches](const streaming::RoundView&) { report_finished_batches(); };
        result = streaming::run_pipeline(loop, cluster, allocator, runtime, rng, hooks);
    }
    report_finished_batches();

    // The loop hands back the last stage's samples in whatever order they finished. Put them in input order.
    std::vector<cosmos_xenna::ray_utils::ObjectHandle> ordered = result.outputs;
    std::stable_sort(ordered.begin(), ordered.end(),
                     [&runtime](cosmos_xenna::ray_utils::ObjectHandle a, cosmos_xenna::ray_utils::ObjectHandle b) {
                         return runtime.sample_key(a) < runtime.sample_key(b);
                     });
    std::vector<std::string> outputs;
    outputs.reserve(ordered.size());
    for (cosmos_xenna::ray_utils::ObjectHandle handle : ordered) {
        outputs.push_back(runtime.sample_text(handle));
    }

    const std::vector<RayStageCounters>& counters = runtime.counters();
    std::vector<StageRunStats> collected;
    for (std::size_t s = 0; s < plans.size(); ++s) {
        StageRunStats done;
        done.name = plans[s].name;
        done.num_workers = plans[s].barrier ? 1 : plans[s].num_workers;
        done.batches_in = counters[s].tasks;
        done.batches_out = counters[s].outputs;
        done.failures = counters[s].failures;
        collected.push_back(done);
        if (options_.verbose) {
            std::cerr << "curator-ray-api: loop stage " << s << " " << done.name << " (" << done.num_workers
                      << " workers): " << counters[s].actors_created << " actors created, "
                      << counters[s].actor_restarts << " actor replacements, " << counters[s].lost_calls
                      << " lost calls, " << counters[s].worker_restarts << " worker restarts, " << done.batches_in
                      << " tasks -> " << done.batches_out << " outputs, " << done.failures << " failures\n";
        }
    }
    if (stats != nullptr) {
        *stats = std::move(collected);
    }
    return outputs;
}

}  // namespace curator
