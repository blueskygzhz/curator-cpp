#ifndef CURATOR_BACKENDS_PIPELINE_SPEC_H
#define CURATOR_BACKENDS_PIPELINE_SPEC_H

// Driver-side pipeline description for the Ray backend: the C++ counterpart of the list of
// ProcessingStage objects the upstream executors receive. A pipeline is described as JSON —
// one entry per stage, carrying the registry identity (class name + config object) that the
// workers rebuild the stage from — so the same description drives local and distributed runs.
//
// Ray-free and C++11, like the rest of the pure backends helpers, so it is covered by the
// ordinary test suite; backends/ray.cc uses the plans it produces.
//
// Accepted JSON: either the pipeline object
//   {"stages": [{"name": "score", "class": "ScoreFilter", "config": {"preset": "english"}},
//               {"class": "TextLengthFilter", "config": {"min_length": 100}}],
//    "output": {"fields": ["id", "text"], "force_ascii": false}}
// or a bare array of stage objects, or a single stage object (its keys are all stage keys).

#include <string>
#include <vector>

#include "curator/backends/utils.h"
#include "curator/stages/base.h"

namespace curator {

struct StageSpec {
    std::string name;
    std::string class_name;
    std::string config_json;
    // Optional per-stage stage spec object ("stage_spec" in the pipeline JSON), with the same keys
    // as the stage's xenna_stage_spec(). Empty means the stage's own xenna_stage_spec() applies.
    std::string stage_spec_json;
};

// Result-side options, mirrors the CLI's --output-field / --force-ascii.
struct PipelineOutput {
    std::vector<std::string> fields;  // empty: every column, in first-seen order
    bool force_ascii = false;
};

struct PipelineDescription {
    std::vector<StageSpec> stages;
    PipelineOutput output;
};

// Parses a pipeline description. Throws std::invalid_argument for malformed JSON, a stage without
// a "class", no stages at all, or unknown top-level keys; the stage configs themselves are validated
// by plan_stages (or, on a worker, by build_stage).
PipelineDescription parse_pipeline_description(const std::string& json);

// Reads and parses a pipeline description file. Throws std::invalid_argument when it cannot be read.
PipelineDescription read_pipeline_description(const std::string& path);

// XennaExecutor._default_pipeline_config() as the driver applies it: upstream reads these keys
// from the executor config and hands them to cosmos_xenna's PipelineConfig.
// kServing: upstream ExecutionMode.SERVING (specs.py line 60). The loop runs until its source gives the stop item, and
// its inputs and results pass through the driver's queues (see RayExecutor::run_serving).
enum class ExecutionMode { kStreaming = 0, kBatch = 1, kServing = 2 };

struct PipelineOptions {
    ExecutionMode execution_mode = ExecutionMode::kStreaming;
    long long logging_interval_s = 60;
    bool ignore_failures = false;
    double cpu_allocation_percentage = 0.95;
    double autoscale_interval_s = 180.0;
};

// The names of the execution modes, as the executor config's "execution_mode" key and the --execution-mode flag spell
// them: "streaming", "batch", "serving". Throws std::invalid_argument for any other name.
ExecutionMode execution_mode_from_name(const std::string& name);

// XennaExecutor._get_pipeline_config() over a driver config object: present keys override the
// defaults, absent keys fall back to them, unknown keys are ignored (the upstream config is a
// plain dict). Throws std::invalid_argument for a present key with the wrong type, and for an
// execution_mode other than "streaming"/"batch"/"serving".
PipelineOptions read_pipeline_options(const JsonMap& config);

// One stage ready for execution: the spec plus everything the executor needs to size the actor
// pool, without the stage object itself (the driver never runs the stage).
struct StagePlan {
    std::string name;
    std::string class_name;
    std::string config_json;
    // ProcessingStage::is_barrier(): the stage needs its whole input in one batch, so the executor
    // merges every upstream output and runs it once. Barrier stages start no actor pool.
    bool barrier = false;
    // ProcessingStage::is_resumable: false refuses a checkpoint_path run (upstream
    // Pipeline.run's non_resumable check).
    bool is_resumable = true;
    // Batches of this many records are handed to the stage (1 when it declares none).
    long long batch_size = 1;
    // Number of actors in this stage's pool: num_workers() when set, num_workers_per_node() times
    // node_count when set, otherwise one. Never 0.
    long long num_workers = 1;
    Resources resources;
    // Stage-supplied Ray runtime env (ProcessingStage::runtime_env(), a raw JSON object fragment;
    // empty when unset). Upstream's XennaStageAdapter.env_info forwards exactly this to the stage's
    // actors, so it takes precedence over the driver-wide executor-config env.
    std::string runtime_env_json;
    // The cosmos_xenna StageSpec knobs upstream copies out of each stage's stage spec (Optional
    // upstream, so each keeps a has_* flag; None means "take the pipeline default").
    bool has_num_setup_attempts_python = false;
    long long num_setup_attempts_python = 0;
    bool has_num_run_attempts_python = false;
    long long num_run_attempts_python = 0;
    bool has_ignore_failures = false;
    bool ignore_failures = false;
    bool has_reset_workers_on_failure = false;
    bool reset_workers_on_failure = false;
    bool has_slots_per_actor = false;
    long long slots_per_actor = 0;
    bool has_worker_max_lifetime_m = false;
    long long worker_max_lifetime_m = 0;
    bool has_worker_restart_interval_m = false;
    long long worker_restart_interval_m = 0;
    bool has_max_setup_failure_percentage = false;
    double max_setup_failure_percentage = 0.0;
};

// Builds the stage from the registry to validate its config and read its sizing, then derives the
// plan. node_count feeds num_workers_per_node (the driver sets it to the number of live nodes when it reads them from
// the dashboard, see RayExecutorOptions::cluster_nodes; otherwise it is the virtual node count). Throws
// std::invalid_argument for an unknown class, a bad config, or the
// worker-sizing conflicts upstream's XennaExecutor.execute() rejects.
std::vector<StagePlan> plan_stages(const std::vector<StageSpec>& specs, long long node_count);

// Production gate for accelerator stages. A stage that asks for GPUs needs --allow-gpu, and an SPMD stage needs
// --allow-spmd; both are off by default, so a run refuses them before any actor is created. A barrier stage starts
// no pool and takes no GPU, so it is never refused here. Throws std::invalid_argument naming the stage and the flag.
void check_accelerator_gate(const std::vector<StagePlan>& plans, bool allow_gpu, bool allow_spmd);

// Effective per-stage value: the spec's own knob when set, else the pipeline default (upstream
// StageSpec.override_with_pipeline_params fills the None fields from PipelineConfig).
long long stage_num_setup_attempts(const StagePlan& plan, const PipelineOptions& options);
long long stage_num_run_attempts(const StagePlan& plan, const PipelineOptions& options);
bool stage_ignore_failures(const StagePlan& plan, const PipelineOptions& options);
bool stage_reset_workers_on_failure(const StagePlan& plan, const PipelineOptions& options);
long long stage_slots_per_actor(const StagePlan& plan, const PipelineOptions& options);
long long stage_worker_max_lifetime_m(const StagePlan& plan, const PipelineOptions& options);
long long stage_worker_restart_interval_m(const StagePlan& plan, const PipelineOptions& options);
double stage_max_setup_failure_percentage(const StagePlan& plan, const PipelineOptions& options);

// Splits JSONL text into consecutive chunks of at most batch_size records (blank lines are dropped).
// Records travel as JSONL between the driver and the workers, so this is how a stage's batch_size
// turns its input into the batches its actors process.
std::vector<std::string> split_jsonl_batches(const std::string& jsonl, long long batch_size);

// Record count of JSONL text (blank lines excluded).
long long count_jsonl_records(const std::string& jsonl);

}  // namespace curator

#endif
