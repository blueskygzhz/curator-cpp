#ifndef CURATOR_BACKENDS_UTILS_H
#define CURATOR_BACKENDS_UTILS_H

#include <string>
#include <vector>

#include "curator/ordered_map.h"

namespace curator {

// Ports of the pure helpers of upstream backends/utils.py. The Ray-dependent functions
// (register_loguru_serializer, get_worker_metadata_and_node_id, get_available_cpu_gpu_resources,
// check_total_gpu_capacity, _setup_stage_on_node, execute_setup_on_node) query the Ray runtime
// and are not ported.

// Executor configs are JSON objects; in this port a config is an insertion-ordered map of raw
// JSON fragments (Python dict semantics).
using JsonMap = OrderedMap;

// merge_executor_configs(): recursive deep merge of nested objects; a nullptr mirrors upstream
// None (both None yields the empty object). Non-object override values overwrite, as upstream.
JsonMap merge_executor_configs(const JsonMap* base_config, const JsonMap* override_config);

// overridden_env_vars(): the pure core of warn_on_env_var_override — the sorted env_vars
// keys whose value changed between the existing and the merged config.
std::vector<std::string> overridden_env_vars(const JsonMap* existing_config,
                                             const JsonMap* merged_config);

// warn_on_env_var_override(): appends the upstream logger.warning text to `warning` when any
// env_var key was overridden (printed to stderr when `warning` is null).
void warn_on_env_var_override(const JsonMap* existing_config, const JsonMap* merged_config,
                              std::string* warning = nullptr);

// RayStageSpecKeys values (backends/utils.py).
namespace ray_stage_spec_keys {
const char* const kIsActorStage = "is_actor_stage";
const char* const kIsFanoutStage = "is_fanout_stage";
const char* const kIsRaftActor = "is_raft_actor";
const char* const kUseTaskWeights = "use_task_weights";
const char* const kIsLshStage = "is_lsh_stage";
const char* const kIsShuffleStage = "is_shuffle_stage";
const char* const kMaxCallsPerWorker = "max_calls_per_worker";
const char* const kMinWorkers = "min_workers";
const char* const kMaxWorkers = "max_workers";
const char* const kInitialWorkers = "initial_workers";
const char* const kRayRemoteArgs = "ray_remote_args";
const char* const kRayNumCpus = "ray_num_cpus";
}  // namespace ray_stage_spec_keys

// ACTOR_POOL_SIZING_KEYS order (min_workers, max_workers, initial_workers).
std::vector<std::string> actor_pool_sizing_keys();

// get_configured_actor_pool_sizing_keys(): configured sizing keys in ACTOR_POOL_SIZING_KEYS
// order, regardless of the order they appear in the spec.
std::vector<std::string> get_configured_actor_pool_sizing_keys(
    const std::vector<std::string>& ray_stage_spec_keys);

// validate_num_workers_per_node(): has_value=false mirrors upstream None. Throws
// std::invalid_argument with the upstream ValueError message for non-positive or non-finite
// values (the upstream TypeError for non-numeric/bool values has no C++ counterpart).
double validate_num_workers_per_node(bool has_value, double value, const std::string& stage_name);

// get_num_workers_for_nodes(): max(1, ceil(per_node * node_count)); a non-finite product is
// rejected with the upstream message.
long long get_num_workers_for_nodes(double num_workers_per_node, long long node_count,
                                    const std::string& stage_name);

// Port of ProcessingStage._validate_worker_sizing() (stages/base.py) as a free function: at
// most one of num_workers / num_workers_per_node / actor-pool sizing keys may be configured.
void validate_worker_sizing(const std::string& stage_name, bool has_num_workers,
                            bool has_num_workers_per_node,
                            const std::vector<std::string>& configured_sizing_keys);

// Python repr(double) for the integral/short-decimal values used by these configs
// (e.g. 1.0 -> "1.0", 2.5 -> "2.5").
std::string py_float_repr(double value);

}  // namespace curator

#endif
