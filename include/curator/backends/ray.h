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
#include <functional>
#include <string>
#include <utility>
#include <vector>

#include "curator/backends/pipeline_spec.h"

namespace curator {

// Which scheduler run_pipeline uses. The streaming/batch loop is the default: curator-ray-api runs it unless
// --executor pools is given.
//   kStreamingLoop (default, --executor loop): the ported cosmos-xenna run_pipeline schedules the pools, and its
//     autoscaler sizes them. execution_mode selects the loop: STREAMING runs the streaming loop (streaming_loop.h, with
//     the autoscaler), BATCH runs the batch loop (batch.h, one stage after another). It needs cluster_cpus (and
//     cluster_gpus when a stage needs GPUs). With cluster_nodes (the cluster's real nodes) the scheduler's nodes are
//     those Ray nodes, and each actor is pinned to its allocation node (ray_actor_runtime.h). Without them the nodes are
//     virtual, actors are not pinned, and a GPU stage is refused before the run.
//   kStageActorPools (--executor pools): the older path, one actor pool per stage, fed by the driver in STREAMING or
//     BATCH order. It is used only when selected explicitly.
enum class RayExecutionPath { kStreamingLoop, kStageActorPools };

// What the loop does when a stage actor dies in the middle of a call (--actor-death; loop only).
//   kFail (default, upstream): the run fails at once and no output is written. Upstream's _process_completed_task
//     (cosmos_xenna ray_utils/actor_pool.py 1422-1460) calls ray.get on the call's ref with no try/except, so the
//     RayActorError of a dead actor leaves update() (streaming.py 674, no handler) and the pipeline fails.
//   kRetry (non-upstream, --actor-death retry): the calls the dead actor held are resubmitted to a replacement actor
//     (the same worker id, a new generation), up to kMaxCallRetries times per call. Upstream has no such recovery
//     (no max_restarts, no max_task_retries anywhere in cosmos_xenna). The cost: every chunk the dead actor had in
//     flight is computed again, and the replacement runs the stage's setup again.
// A setup call lost to its actor is a setup failure under both policies (max_setup_failure_percentage, upstream
// 837-881). The pools path (--executor pools) has its own failure handling and does not use this option.
enum class ActorDeathPolicy { kFail, kRetry };

// The inputs and results of a SERVING run (execution_mode "serving"). Upstream's serving queues are in-process queues
// (specs.py ServingQueues); here the driver supplies them, and the loop reaches them through this interface. The
// driver's implementation is a directory queue (src/ray_api/directory_queue.h).
enum class ServingInput { kEmpty, kItem, kStop };

class ServingIo {
public:
    virtual ~ServingIo() {}
    // source.get(block=False): kEmpty when no input is queued, kStop for the termination item (the run ends), and kItem
    // with *text set to the input's JSONL text. The inputs are numbered 0, 1, ... in the order kItem is returned; the
    // number is the index the result is handed back with.
    virtual ServingInput next_input(std::string* text) = 0;
    // sink.put(result) for input `index`: the last stage's output of that input, as JSONL text. Called once per input
    // that produces records (an input whose records are all dropped has no result).
    virtual void put_result(std::size_t index, const std::string& text) = 0;
};

// One live node of the Ray cluster, as the dashboard reports it (src/ray_api/cluster_cpus.h).
struct ClusterNode {
    // The Ray node id: the scheduler's name of the node, and the node an allocation refers to.
    std::string node_id;
    // The node's IP address. Ray gives every node the resource "node:<ip>", which pins an actor to it.
    std::string ip;
    // The node's CPUs (raylet.resourcesTotal.CPU) and GPUs (raylet.resourcesTotal.GPU).
    double cpus = 0.0;
    double gpus = 0.0;
    // The hardware index of each GPU, as CUDA_VISIBLE_DEVICES names it (one entry per GPU).
    std::vector<int> gpu_indices;
};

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
    // Cluster size used to expand num_workers_per_node into a pool size. With cluster_nodes it is their count (the
    // driver sets it); otherwise it is the virtual node count (--num-nodes, default 1 = one node's worth of workers).
    long long node_count = 1;
    // The cluster's real nodes (the driver reads them from the dashboard when --num-nodes, --cluster-cpus and
    // --cluster-gpus are not given). When non-empty the loop schedules on these nodes, named by their Ray node ids, and
    // pins each actor to its allocation node. When empty the nodes are virtual: node_count nodes split from cluster_cpus
    // and cluster_gpus, and no actor is pinned. Ignored by the pools path.
    std::vector<ClusterNode> cluster_nodes;
    // Total CPUs the cluster offers, declared by the operator (--cluster-cpus). libray_api exposes no
    // resource query, so when this is set the driver rejects, before starting anything, a stage whose
    // num_workers x cpus cannot fit. 0 disables the check. The loop needs it: when --cluster-cpus is not
    // given, curator-ray-api fills it from the dashboard before the run (the sum over cluster_nodes, when given).
    double cluster_cpus = 0.0;
    // Longest the driver waits with work in flight and no batch finishing. A batch whose actor died
    // never resolves, so without this the run would wait forever (--stall-timeout-s). On the loop path a
    // call that gets no result in this time fails the run under kFail, and is resubmitted under kRetry.
    double stall_timeout_s = 600.0;
    // What happens when a stage actor dies mid-call on the loop path (see ActorDeathPolicy). Default fail, as upstream.
    ActorDeathPolicy actor_death = ActorDeathPolicy::kFail;
    // GPUs the cluster offers, declared by the operator (--cluster-gpus), checked like cluster_cpus (the sum over
    // cluster_nodes, when given). 0 disables the check.
    double cluster_gpus = 0.0;
    // Batches each actor may have in flight. The pool stays saturated without buffering the whole
    // input, like the bounded queues of the upstream streaming pipeline.
    std::size_t max_in_flight_per_stage = 8;
    // XennaExecutor config keys (see read_pipeline_options). Absent in the merged executor config
    // means the upstream defaults; when an executor config is supplied, its keys are read from it.
    // execution_mode selects the scheduler: STREAMING (default) lets stages overlap, BATCH (Xenna's
    // batch mode) starts a stage only after the previous one has finished, SERVING runs until the
    // source stops (run_serving; the loop executor only).
    PipelineOptions pipeline;
    // --execution-mode: "streaming", "batch" or "serving", applied over the executor config's execution_mode when not
    // empty. Empty keeps the config's value.
    std::string execution_mode;
    // Pipeline.run(checkpoint_path=...) resumability directory (local filesystem path). When set,
    // every stage must be is_resumable and source partitions whose deterministic id is already
    // completed are skipped on rerun.
    std::string checkpoint_path;
    // True when the merged executor config carried at least one pipeline key, so `pipeline` holds
    // config values rather than the defaults.
    bool has_pipeline_config = false;
    bool verbose = false;
};

// Called once for every input batch as soon as all of its outputs are final (the batch's samples have left every
// stage but the last). `outputs` are the last stage's JSONL outputs of that batch, in order (empty when every record
// was filtered out); `ok` is false when a stage failed one of the batch's calls (ignore_failures). Batches are
// reported in whatever order they finish; batch_index is the index into the `batches` argument. Loop executor only.
using BatchDoneCallback =
    std::function<void(std::size_t batch_index, const std::vector<std::string>& outputs, bool ok)>;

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

    // Runs the pipeline over `partitions`: each partition is a list of JSONL files, and it is one batch (the files'
    // texts concatenated in path order, matching FilePartitioningStage / JsonlReaderStage batching). A partition's files
    // are read when the first stage takes it (loop executor, as upstream's reader stage), so a partition the run never
    // takes is never read. Every stage has its own actor pool; outputs flow to the next stage as they finish (STREAMING)
    // or after the previous stage completes (BATCH). Returns the final stage's batches as JSONL strings, in input order.
    // Throws std::runtime_error if a stage failed a batch without ignore_failures, after the run; throws
    // std::invalid_argument when a file cannot be read.
    // With on_batch_done (loop executor only), every batch is also reported through the callback as it completes; see
    // BatchDoneCallback. A barrier stage cannot be combined with it: its output is not attributable to one batch.
    std::vector<std::string> run_pipeline(const std::vector<StagePlan>& plans,
                                          const std::vector<std::vector<std::string>>& partitions,
                                          std::vector<StageRunStats>* stats = nullptr,
                                          const BatchDoneCallback& on_batch_done = BatchDoneCallback());

    // Runs the pipeline in SERVING mode (execution_mode "serving", loop executor only). The loop polls io for inputs
    // as they arrive (upstream streaming.py lines 697-709), hands each finished input's result back to io (lines
    // 723-727), and ends when io gives the stop item (lines 703-705), once the loop is quiescent (see ServingIoSource in
    // backends/ray.cc); a SERVING run never ends because its input ran out. Each input is one call per stage (no chunking), so an input is one result. Throws std::invalid_argument
    // when the mode is not serving, when the executor is not the loop, or when a stage is a barrier.
    void run_serving(const std::vector<StagePlan>& plans, ServingIo& io,
                     std::vector<StageRunStats>* stats = nullptr);

    // True when the resolved execution mode is serving (the driver picks run_serving over run_pipeline with it).
    bool serving_mode() const { return pipeline_.execution_mode == ExecutionMode::kServing; }

    // Merged actor environment (config env_vars + --env-vars), exposed for testing/diagnostics.
    const std::vector<std::pair<std::string, std::string>>& env() const { return env_; }

private:
    // Resolved pipeline knobs (options_.pipeline, or the Xenna defaults when no executor config
    // supplied them).
    const PipelineOptions& pipeline_options() const { return pipeline_; }

    // The kStreamingLoop path of run_pipeline (see RayExecutionPath). Same inputs and outputs. With a serving io, the
    // partitions are ignored and the inputs come from io (run_serving).
    std::vector<std::string> run_pipeline_loop(const std::vector<StagePlan>& plans,
                                               const std::vector<std::vector<std::string>>& partitions,
                                               std::vector<StageRunStats>* stats, ServingIo* serving,
                                               const BatchDoneCallback& on_batch_done = BatchDoneCallback());

    RayExecutorOptions options_;
    PipelineOptions pipeline_;
    std::vector<std::pair<std::string, std::string>> env_;
    bool initialized_;
};

}  // namespace curator

#endif
