#ifndef CURATOR_BACKENDS_RAY_ACTOR_POOL_UTILS_H
#define CURATOR_BACKENDS_RAY_ACTOR_POOL_UTILS_H

#include <stdexcept>
#include <string>
#include <utility>

#include "curator/stages/base.h"

namespace curator {

// Ports of the pure resource math of upstream backends/ray_actor_pool/utils.py. The functions
// that query the Ray cluster (calculate_optimal_actors_for_stage, ..._with_wait,
// create_named_ray_actor_pool_stage_adapter) and the time.sleep wait loop need the Ray runtime
// and are not ported.

// _NoResourcesAvailableError (a ValueError subclass upstream).
class NoResourcesAvailableError : public std::invalid_argument {
public:
    explicit NoResourcesAvailableError(const std::string& message) : std::invalid_argument(message) {}
};

// get_available_actor_pool_resources(): the availability snapshot is supplied by the caller
// (upstream queries Ray via get_available_cpu_gpu_resources first).
std::pair<double, double> available_actor_pool_resources(double available_cpus, double available_gpus,
                                                         double reserved_cpus, double reserved_gpus);

// update_resource_baseline(): pairwise high-water mark of the baseline and the current snapshot.
std::pair<double, double> update_resource_baseline(const std::pair<double, double>& resource_baseline,
                                                   const std::pair<double, double>& current_available);

// calculate_optimal_actors_for_resources(): the pure sizing logic; the availability snapshot and
// the alive node count are supplied by the caller. has_num_workers / has_num_workers_per_node
// mirror upstream None. The cap warning text (upstream logger.warning) is written to `warning`
// when provided. Throws NoResourcesAvailableError exactly like the upstream _NoResourcesAvailableError.
long long calculate_optimal_actors_for_resources(const std::string& stage_name,
                                                 const Resources& resources, bool has_batch_size,
                                                 long long batch_size, long long num_tasks,
                                                 double available_cpus, double available_gpus,
                                                 bool has_num_workers, long long num_workers,
                                                 bool has_num_workers_per_node,
                                                 double num_workers_per_node, long long num_nodes,
                                                 std::string* warning = nullptr);

}  // namespace curator

#endif
