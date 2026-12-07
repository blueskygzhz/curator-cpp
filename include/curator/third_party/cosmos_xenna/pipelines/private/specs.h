#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_SPECS_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_SPECS_H

#include <string>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace private_ {

// Ports of the pure pieces of upstream cosmos_xenna/pipelines/private/specs.py
// (cosmos-xenna v0.2.0). The Stage ABC, WrappedStage plumbing and the Ray-facing pipeline
// runner stay with the runtime and are not ported. `private` is a C++ keyword, so the namespace
// is named private_.

enum class ExecutionMode { kStreaming = 0, kBatch = 1, kServing = 2 };

enum class VerbosityLevel { kNone = 0, kInfo = 1, kDebug = 2 };

// StreamingSpecificSpec (attr-class port) with upstream defaults. `60 * 3.0` is 180.0 upstream,
// not 180.
struct StreamingSpecificSpec {
    double autoscale_interval_s = 180.0;
    double autoscale_speed_estimation_window_duration_s = 180.0;
    long long autoscale_speed_estimation_min_data_points = 5;
    double max_queued_multiplier = 1.0;
    long long max_queued_lower_bound = 8;
    VerbosityLevel autoscaler_verbosity_level = VerbosityLevel::kNone;
    VerbosityLevel executor_verbosity_level = VerbosityLevel::kInfo;
};

// PipelineConfig (attr-class port) with upstream defaults. The upstream field
// logging_interval_s is annotated float but its default is the int 60; both spellings
// round-trip with their Python repr ("60" for ints, "60.5"/"60.0" for floats), so the
// port keeps an is-int flag alongside the double value.
struct PipelineConfig {
    ExecutionMode execution_mode = ExecutionMode::kStreaming;
    long long num_setup_attempts_python = 1;
    long long num_run_attempts_python = 1;
    bool has_max_setup_failure_percentage = false;
    double max_setup_failure_percentage = 0.0;
    bool ignore_failures = false;
    bool reset_workers_on_failure = false;
    long long slots_per_actor = 2;
    bool enable_work_stealing = false;
    long long max_tasks_to_poll_per_chunk = 8;
    long long worker_max_lifetime_m = 0;
    long long worker_restart_interval_m = 1;
    bool logging_interval_s_is_int = true;
    double logging_interval_s = 60.0;
    bool failures_return_nones = false;
    bool return_last_stage_outputs = false;
    VerbosityLevel actor_pool_verbosity_level = VerbosityLevel::kInfo;
    VerbosityLevel monitoring_verbosity_level = VerbosityLevel::kInfo;
    bool has_mode_specific = false;
    StreamingSpecificSpec mode_specific;
    bool log_worker_allocation_layout = false;
    double cpu_allocation_percentage = 0.95;
    bool clear_cuda_visible_devices_on_cpu_actors = true;
};

// The attrs-generated repr, e.g. "PipelineConfig(execution_mode=<ExecutionMode.STREAMING: 0>, ...)".
std::string streaming_specific_spec_repr(const StreamingSpecificSpec& spec);
std::string pipeline_config_repr(const PipelineConfig& config);

// StageSpec (attr-class port). The stage object itself is reduced to its class name; the
// Optional fields keep a has_* flag because None is meaningful upstream (override_with_pipeline
// params only fills in None fields).
struct StageSpec {
    std::string stage_class_name;
    bool has_num_workers = false;
    long long num_workers = 0;
    bool has_num_workers_per_node = false;
    double num_workers_per_node = 0.0;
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
    bool has_over_provision_factor = false;
    double over_provision_factor = 0.0;
};

// StageSpec.name(): the bare class name, or "Stage %02d - <class name>" with an index.
std::string stage_spec_name(const StageSpec& spec, bool has_index, long long index);

// StageSpec.validate(): raises std::invalid_argument with the upstream message when both
// num_workers and num_workers_per_node are set. The to_worker_shape() delegation succeeds for
// any shape in this port and is not observable.
void stage_spec_validate(const StageSpec& spec);

// StageSpec.override_with_pipeline_params(): fills the eight shared fields from the pipeline
// config when they are None. The upstream config has a concrete value for every one of them
// except max_setup_failure_percentage, which stays None.
StageSpec stage_spec_override_with_pipeline_params(const StageSpec& spec,
                                                   const PipelineConfig& config);

// DashboardSpec.get_ip().
std::string dashboard_spec_get_ip(long long port);

// One entry of PipelineSpec.__str__'s stage rendering. `resources_text` is the pre-rendered
// str(stage.required_resources) (upstream renders the Rust-backed Resources there, which is not
// portable; the caller supplies the exact text).
struct PipelineSpecStageView {
    StageSpec spec;
    std::string resources_text;
};

struct PipelineSpecView {
    PipelineConfig config;
    bool has_job_info = false;
    std::string job_info_pipeline_type;
    std::string job_info_pipeline_version;
    std::string job_info_pipeline_mode;
    std::vector<PipelineSpecStageView> stages;
};

// PipelineSpec.__str__(). serving_queues is rendered as None: a non-None value embeds the
// repr() of multiprocessing.Queue objects (memory addresses), which is not deterministic.
std::string pipeline_spec_to_string(const PipelineSpecView& spec);

// The observable pure result of make_actor_pool_stage_from_stage_spec(): the six non-None
// asserts (checked in upstream order, throwing std::invalid_argument with an empty message),
// the stage name, and the modify_cuda_visible_devices_env_var decision
// (approx.float_gt(required_gpus, 0.0) ? true : clear_cuda_visible_devices_on_cpu_actors).
struct ActorPoolStageParams {
    std::string name;
    bool modify_cuda_visible_devices_env_var = false;
};

ActorPoolStageParams make_actor_pool_stage_params(
    const PipelineConfig& pipeline_config, const StageSpec& spec, long long stage_idx,
    double required_gpus, long long stage_batch_size);

}  // namespace private_
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif
