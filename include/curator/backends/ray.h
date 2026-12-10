#ifndef CURATOR_BACKENDS_RAY_H
#define CURATOR_BACKENDS_RAY_H

// RayExecutor: the libray_api-backed executor backend — the C++ counterpart of upstream's
// Ray/Xenna execution path (backends/xenna/executor.py plus the Ray actor pool it builds). It runs
// a pipeline of stages as one actor pool per stage: each stage's actors rebuild the stage from its
// registry identity (class name + JSON config) and run process_data on the batches assigned to
// them, and the batches produced by one stage become the input of the next.
//
// Only compiled into the curator-ray-api targets (C++17, see src/ray_api/CMakeLists.txt for the
// ABI requirement).
//
// Driver-facing flow, mirroring backends/utils.py + the upstream executor config handling:
//   * the executor configs are deep-merged in C++ (merge_executor_configs), the env_vars override
//     warning is emitted (warn_on_env_var_override), and num_workers_per_node is validated
//   * the merged runtime_env.env_vars plus --env-vars become each actor's runtime env
//   * stage worker sizing (num_workers / num_workers_per_node) comes from the stage itself, as in
//     the upstream Xenna stage specs

#include <cstddef>
#include <string>
#include <utility>
#include <vector>

#include "curator/backends/pipeline_spec.h"

namespace curator {

// Which scheduler run_pipeline uses. The streaming/batch loop is the default: curator-ray-api runs it unless
// --executor pools is given.
//   kStreamingLoop (default, --executor loop): the ported cosmos-xenna run_pipeline schedules the pools, and its
//     autoscaler sizes them. execution_mode selects the loop: STREAMING runs the streaming loop (streaming_loop.h, with
//     the autoscaler), BATCH runs the batch loop (batch.h, one stage after another). It needs cluster_cpus and rejects
//     GPU stages (not placed by the loop yet).
//   kStageActorPools (--executor pools): the older path, one actor pool per stage, fed by the driver in STREAMING or
//     BATCH order. It is used only when selected explicitly.
enum class RayExecutionPath { kStreamingLoop, kStageActorPools };

struct RayExecutorOptions {
    // Scheduler of run_pipeline (see RayExecutionPath).
    RayExecutionPath execution_path = RayExecutionPath::kStreamingLoop;
    // kStreamingLoop only: CPUs each non-barrier worker reserves, in the scheduler and on Ray. 0 keeps the stage's
    // own cpus. Needed to run two 20-worker stages on a 32-CPU cluster, where the stages' default of 1 CPU each
    // would be refused (40 > 30 usable CPUs, as upstream refuses it).
    double worker_cpus = 0.0;
    // GCS address as host:port ("ray://" prefix is stripped; an empty address selects
    // libray_api local mode). When empty, RAY_ADDRESS is consulted; "auto" is rejected because
    // libray_api needs a literal address.
    std::string address;
    // Executor config paths, mirrors upstream executor_config / existing_executor_config
    // (override deep-merged over base).
    std::string executor_config;
    std::string existing_executor_config;
    // JSON object of extra env vars, merged last (wins over config env_vars).
    std::string env_vars;
    // Cluster size used to expand num_workers_per_node into a pool size. The C++ Ray API exposes
    // no node list, so it is a driver option (default 1 = one node's worth of workers).
    long long node_count = 1;
    // Total CPUs the cluster offers, declared by the operator (--cluster-cpus). libray_api exposes no
    // resource query, so when this is set the driver rejects, before starting anything, a stage whose
    // num_workers x cpus cannot fit. 0 disables the check. The loop needs it: when --cluster-cpus is not
    // given, curator-ray-api fills it from the dashboard before the run.
    double cluster_cpus = 0.0;
    // Longest the driver waits with work in flight and no batch finishing. A batch whose actor died
    // never resolves, so without this the run would wait forever (--stall-timeout-s).
    double stall_timeout_s = 600.0;
    // GPUs the cluster offers, declared by the operator (--cluster-gpus), checked like cluster_cpus.
    // 0 disables the check.
    double cluster_gpus = 0.0;
    // Batches each actor may have in flight. The pool stays saturated without buffering the whole
    // input, like the bounded queues of the upstream streaming pipeline.
    std::size_t max_in_flight_per_stage = 8;
    // XennaExecutor config keys (see read_pipeline_options). Absent in the merged executor config
    // means the upstream defaults; when an executor config is supplied, its keys are read from it.
    // execution_mode selects the scheduler: STREAMING (default) lets stages overlap, BATCH (Xenna's
    // batch mode) starts a stage only after the previous one has finished.
    PipelineOptions pipeline;
    // True when the merged executor config carried at least one pipeline key, so `pipeline` holds
    // config values rather than the defaults.
    bool has_pipeline_config = false;
    bool verbose = false;
};

// One stage's result after a pipeline run.
struct StageRunStats {
    std::string name;
    long long num_workers = 0;
    long long batches_in = 0;
    long long batches_out = 0;
    long long records_in = 0;
    long long records_out = 0;
    long long failures = 0;
};

class RayExecutor {
public:
    // Merges/validates the executor configs and builds the actor environment; does not touch the Ray
    // runtime yet (call init()).
    explicit RayExecutor(const RayExecutorOptions& options);
    ~RayExecutor();

    // Connects to the cluster (or starts a local one for an empty address).
    // code_search_path is where Ray workers find libcurator-ray-worker.so.
    void init(const std::string& code_search_path);

    // Runs the pipeline over `batches` (each one JSONL text; the driver makes one batch per file
    // partition, matching FilePartitioningStage / JsonlReaderStage batching). Every stage has its own
    // actor pool; outputs flow to the next stage as they finish (STREAMING) or after the previous
    // stage completes (BATCH). Returns the final stage's batches as JSONL strings, in input order.
    // Throws std::runtime_error if a stage failed a batch without ignore_failures, after the run.
    std::vector<std::string> run_pipeline(const std::vector<StagePlan>& plans,
                                          const std::vector<std::string>& batches,
                                          std::vector<StageRunStats>* stats = nullptr);

    // Merged actor environment (config env_vars + --env-vars), exposed for testing/diagnostics.
    const std::vector<std::pair<std::string, std::string>>& env() const { return env_; }

private:
    // Resolved pipeline knobs (options_.pipeline, or the Xenna defaults when no executor config
    // supplied them).
    const PipelineOptions& pipeline_options() const { return pipeline_; }

    // The kStreamingLoop path of run_pipeline (see RayExecutionPath). Same inputs and outputs.
    std::vector<std::string> run_pipeline_loop(const std::vector<StagePlan>& plans,
                                               const std::vector<std::string>& batches,
                                               std::vector<StageRunStats>* stats);

    RayExecutorOptions options_;
    PipelineOptions pipeline_;
    std::vector<std::pair<std::string, std::string>> env_;
    bool initialized_;
};

}  // namespace curator

#endif
