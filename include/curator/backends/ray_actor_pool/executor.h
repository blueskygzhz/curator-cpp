#ifndef CURATOR_BACKENDS_RAY_ACTOR_POOL_EXECUTOR_H
#define CURATOR_BACKENDS_RAY_ACTOR_POOL_EXECUTOR_H

#include <string>
#include <utility>
#include <vector>

#include "curator/backends/utils.h"
#include "curator/stages/base.h"

namespace curator {

// Ports of the pure helpers of upstream backends/ray_actor_pool/executor.py
// (_parse_runtime_env, _get_actor_options, _get_stage_spec, _generate_task_batches). The
// RayActorPoolExecutor class itself drives Ray actor pools and is not ported.

// _parse_runtime_env(): deep-copies the config, ensures an env_vars object, and forces
// RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES to "". `warning` receives the upstream
// logger.warning text when that variable was already set.
JsonMap parse_runtime_env(const JsonMap& runtime_env, std::string* warning = nullptr);

// _get_actor_options(): num_cpus/num_gpus from the stage resources plus the SPREAD scheduling
// strategy when num_workers_per_node is configured.
JsonMap actor_options(const Resources& resources, bool has_num_workers_per_node);

// _get_stage_spec(): rejects use_task_weights on a non-RAFT stage with the upstream
// RuntimeError message (std::runtime_error here); returns the spec unchanged otherwise.
// is_raft_actor missing/falsey counts as "not a RAFT stage", like the upstream .get default.
JsonMap validate_stage_spec(const std::string& stage_name, const JsonMap& ray_stage_spec);

// _generate_task_batches(): operates on task indices (0..num_tasks-1) instead of Task objects
// and returns batches of indices. task_weights empty mirrors upstream None; the weighted path
// replicates the stable descending sort and the (weight, batch length) argmin; the unweighted
// num_output_tasks path replicates numpy.array_split sizes (extra items land in the first
// batches, empty batches dropped, num_output_tasks <= 0 rejected with numpy's message).
std::vector<std::vector<long long>> generate_task_batches(long long num_tasks, bool has_batch_size,
                                                          long long batch_size,
                                                          bool has_num_output_tasks,
                                                          long long num_output_tasks,
                                                          const std::vector<long long>& task_weights);

}  // namespace curator

#endif
