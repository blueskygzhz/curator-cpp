// Port of the pure pieces of upstream cosmos_xenna/pipelines/private/specs.py
// (cosmos-xenna v0.2.0).

#include "curator/third_party/cosmos_xenna/pipelines/private/specs.h"

#include <cstdio>
#include <stdexcept>

#include "curator/backends/utils.h"
#include "curator/third_party/cosmos_xenna/utils/approx.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace private_ {

namespace {

std::string py_repr_string(const std::string& text) {
    const bool has_single = text.find('\'') != std::string::npos;
    const bool has_double = text.find('"') != std::string::npos;
    const char quote = (has_single && !has_double) ? '"' : '\'';
    std::string out;
    out.push_back(quote);
    for (const char c : text) {
        if (c == quote || c == '\\') {
            out.push_back('\\');
            out.push_back(c);
        } else {
            out.push_back(c);
        }
    }
    out.push_back(quote);
    return out;
}

const char* execution_mode_name(ExecutionMode mode) {
    switch (mode) {
        case ExecutionMode::kStreaming:
            return "STREAMING";
        case ExecutionMode::kBatch:
            return "BATCH";
        case ExecutionMode::kServing:
            return "SERVING";
    }
    return "";
}

const char* verbosity_level_name(VerbosityLevel level) {
    switch (level) {
        case VerbosityLevel::kNone:
            return "NONE";
        case VerbosityLevel::kInfo:
            return "INFO";
        case VerbosityLevel::kDebug:
            return "DEBUG";
    }
    return "";
}

std::string enum_repr(const char* class_name, const char* member_name, int value) {
    std::string out = "<";
    out += class_name;
    out += ".";
    out += member_name;
    out += ": ";
    out += std::to_string(value);
    out += ">";
    return out;
}

std::string verbosity_repr(VerbosityLevel level) {
    return enum_repr("VerbosityLevel", verbosity_level_name(level), static_cast<int>(level));
}

std::string bool_str(bool value) { return value ? "True" : "False"; }

std::string format_stage_index(long long index) {
    char buffer[64];
    std::snprintf(buffer, sizeof(buffer), "%02lld", index);
    return buffer;
}

// Appends "      <name>: <str(value)>\n" for one StageSpec field in upstream field order.
void append_stage_field(std::string* out, const char* name, bool is_none, bool is_bool,
                        bool bool_value, bool is_float, long long int_value, double float_value) {
    *out += "      ";
    *out += name;
    *out += ": ";
    if (is_none) {
        *out += "None";
    } else if (is_bool) {
        *out += bool_str(bool_value);
    } else if (is_float) {
        *out += py_float_repr(float_value);
    } else {
        *out += std::to_string(int_value);
    }
    *out += "\n";
}

}  // namespace

std::string streaming_specific_spec_repr(const StreamingSpecificSpec& spec) {
    std::string out = "StreamingSpecificSpec(autoscale_interval_s=";
    out += py_float_repr(spec.autoscale_interval_s);
    out += ", autoscale_speed_estimation_window_duration_s=";
    out += py_float_repr(spec.autoscale_speed_estimation_window_duration_s);
    out += ", autoscale_speed_estimation_min_data_points=";
    out += std::to_string(spec.autoscale_speed_estimation_min_data_points);
    out += ", max_queued_multiplier=";
    out += py_float_repr(spec.max_queued_multiplier);
    out += ", max_queued_lower_bound=";
    out += std::to_string(spec.max_queued_lower_bound);
    out += ", autoscaler_verbosity_level=";
    out += verbosity_repr(spec.autoscaler_verbosity_level);
    out += ", executor_verbosity_level=";
    out += verbosity_repr(spec.executor_verbosity_level);
    out += ")";
    return out;
}

std::string pipeline_config_repr(const PipelineConfig& config) {
    std::string out = "PipelineConfig(execution_mode=";
    out += enum_repr("ExecutionMode", execution_mode_name(config.execution_mode),
                     static_cast<int>(config.execution_mode));
    out += ", num_setup_attempts_python=";
    out += std::to_string(config.num_setup_attempts_python);
    out += ", num_run_attempts_python=";
    out += std::to_string(config.num_run_attempts_python);
    out += ", max_setup_failure_percentage=";
    out += config.has_max_setup_failure_percentage
               ? py_float_repr(config.max_setup_failure_percentage)
               : "None";
    out += ", ignore_failures=";
    out += bool_str(config.ignore_failures);
    out += ", reset_workers_on_failure=";
    out += bool_str(config.reset_workers_on_failure);
    out += ", slots_per_actor=";
    out += std::to_string(config.slots_per_actor);
    out += ", enable_work_stealing=";
    out += bool_str(config.enable_work_stealing);
    out += ", max_tasks_to_poll_per_chunk=";
    out += std::to_string(config.max_tasks_to_poll_per_chunk);
    out += ", worker_max_lifetime_m=";
    out += std::to_string(config.worker_max_lifetime_m);
    out += ", worker_restart_interval_m=";
    out += std::to_string(config.worker_restart_interval_m);
    out += ", logging_interval_s=";
    out += config.logging_interval_s_is_int
               ? std::to_string(static_cast<long long>(config.logging_interval_s))
               : py_float_repr(config.logging_interval_s);
    out += ", failures_return_nones=";
    out += bool_str(config.failures_return_nones);
    out += ", return_last_stage_outputs=";
    out += bool_str(config.return_last_stage_outputs);
    out += ", actor_pool_verbosity_level=";
    out += verbosity_repr(config.actor_pool_verbosity_level);
    out += ", monitoring_verbosity_level=";
    out += verbosity_repr(config.monitoring_verbosity_level);
    out += ", mode_specific=";
    out += config.has_mode_specific ? streaming_specific_spec_repr(config.mode_specific) : "None";
    out += ", log_worker_allocation_layout=";
    out += bool_str(config.log_worker_allocation_layout);
    out += ", cpu_allocation_percentage=";
    out += py_float_repr(config.cpu_allocation_percentage);
    out += ", clear_cuda_visible_devices_on_cpu_actors=";
    out += bool_str(config.clear_cuda_visible_devices_on_cpu_actors);
    out += ")";
    return out;
}

std::string stage_spec_name(const StageSpec& spec, bool has_index, long long index) {
    if (!has_index) {
        return spec.stage_class_name;
    }
    return "Stage " + format_stage_index(index) + " - " + spec.stage_class_name;
}

void stage_spec_validate(const StageSpec& spec) {
    if (spec.has_num_workers && spec.has_num_workers_per_node) {
        throw std::invalid_argument(
            "Expected only one of self.num_workers and self.num_workers_per_node to be non-None. "
            "However, got self.num_workers=" +
            std::to_string(spec.num_workers) + " and self.num_workers_per_node=" +
            py_float_repr(spec.num_workers_per_node));
    }
}

StageSpec stage_spec_override_with_pipeline_params(const StageSpec& spec,
                                                   const PipelineConfig& config) {
    StageSpec out = spec;
    if (!out.has_num_setup_attempts_python) {
        out.has_num_setup_attempts_python = true;
        out.num_setup_attempts_python = config.num_setup_attempts_python;
    }
    if (!out.has_num_run_attempts_python) {
        out.has_num_run_attempts_python = true;
        out.num_run_attempts_python = config.num_run_attempts_python;
    }
    if (!out.has_ignore_failures) {
        out.has_ignore_failures = true;
        out.ignore_failures = config.ignore_failures;
    }
    if (!out.has_reset_workers_on_failure) {
        out.has_reset_workers_on_failure = true;
        out.reset_workers_on_failure = config.reset_workers_on_failure;
    }
    if (!out.has_slots_per_actor) {
        out.has_slots_per_actor = true;
        out.slots_per_actor = config.slots_per_actor;
    }
    if (!out.has_worker_max_lifetime_m) {
        out.has_worker_max_lifetime_m = true;
        out.worker_max_lifetime_m = config.worker_max_lifetime_m;
    }
    if (!out.has_worker_restart_interval_m) {
        out.has_worker_restart_interval_m = true;
        out.worker_restart_interval_m = config.worker_restart_interval_m;
    }
    if (!out.has_max_setup_failure_percentage) {
        out.has_max_setup_failure_percentage = config.has_max_setup_failure_percentage;
        out.max_setup_failure_percentage = config.max_setup_failure_percentage;
    }
    return out;
}

std::string dashboard_spec_get_ip(long long port) {
    return "http://127.0.0.1:" + std::to_string(port);
}

std::string pipeline_spec_to_string(const PipelineSpecView& view) {
    std::string out = "PipelineSpec:\n";
    out += "  config: ";
    out += pipeline_config_repr(view.config);
    out += "\n";
    out += "  job_info: ";
    if (!view.has_job_info) {
        out += "None";
    } else {
        out += "JobInfo(pipeline_type=";
        out += py_repr_string(view.job_info_pipeline_type);
        out += ", pipeline_version=";
        out += py_repr_string(view.job_info_pipeline_version);
        out += ", pipeline_mode=";
        out += py_repr_string(view.job_info_pipeline_mode);
        out += ")";
    }
    out += "\n";
    out += "  serving_queues: None\n";
    for (std::size_t i = 0; i < view.stages.size(); ++i) {
        const PipelineSpecStageView& stage = view.stages[i];
        out += "  Stage ";
        out += std::to_string(i);
        out += ":\n";
        out += "   class_name: ";
        out += stage.spec.stage_class_name;
        out += "\n";
        out += "   required_resources: ";
        out += stage.resources_text;
        out += "\n";
        const StageSpec& s = stage.spec;
        append_stage_field(&out, "num_workers", !s.has_num_workers, false, false, false,
                           s.num_workers, 0.0);
        append_stage_field(&out, "num_workers_per_node", !s.has_num_workers_per_node, false,
                           false, true, 0, s.num_workers_per_node);
        append_stage_field(&out, "num_setup_attempts_python", !s.has_num_setup_attempts_python,
                           false, false, false, s.num_setup_attempts_python, 0.0);
        append_stage_field(&out, "num_run_attempts_python", !s.has_num_run_attempts_python, false,
                           false, false, s.num_run_attempts_python, 0.0);
        append_stage_field(&out, "ignore_failures", !s.has_ignore_failures, true,
                           s.ignore_failures, false, 0, 0.0);
        append_stage_field(&out, "reset_workers_on_failure", !s.has_reset_workers_on_failure,
                           true, s.reset_workers_on_failure, false, 0, 0.0);
        append_stage_field(&out, "slots_per_actor", !s.has_slots_per_actor, false, false, false,
                           s.slots_per_actor, 0.0);
        append_stage_field(&out, "worker_max_lifetime_m", !s.has_worker_max_lifetime_m, false,
                           false, false, s.worker_max_lifetime_m, 0.0);
        append_stage_field(&out, "worker_restart_interval_m", !s.has_worker_restart_interval_m,
                           false, false, false, s.worker_restart_interval_m, 0.0);
        append_stage_field(&out, "max_setup_failure_percentage",
                           !s.has_max_setup_failure_percentage, false, false, true, 0,
                           s.max_setup_failure_percentage);
        append_stage_field(&out, "over_provision_factor", !s.has_over_provision_factor, false,
                           false, true, 0, s.over_provision_factor);
    }
    return out;
}

ActorPoolStageParams make_actor_pool_stage_params(const PipelineConfig& pipeline_config,
                                                  const StageSpec& spec, long long stage_idx,
                                                  double required_gpus,
                                                  long long stage_batch_size) {
    (void)stage_batch_size;  // passthrough into Params upstream; not observable here
    // The upstream asserts, in order; AssertionError carries no message.
    if (!spec.has_slots_per_actor || !spec.has_worker_max_lifetime_m ||
        !spec.has_worker_restart_interval_m || !spec.has_num_setup_attempts_python ||
        !spec.has_num_run_attempts_python || !spec.has_ignore_failures ||
        !spec.has_reset_workers_on_failure) {
        throw std::invalid_argument("");
    }
    ActorPoolStageParams out;
    out.name = stage_spec_name(spec, true, stage_idx);
    out.modify_cuda_visible_devices_env_var =
        utils::float_gt(required_gpus, 0.0)
            ? true
            : pipeline_config.clear_cuda_visible_devices_on_cpu_actors;
    return out;
}

}  // namespace private_
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
