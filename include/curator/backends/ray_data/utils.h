#ifndef CURATOR_BACKENDS_RAY_DATA_UTILS_H
#define CURATOR_BACKENDS_RAY_DATA_UTILS_H

#include <string>

#include "curator/backends/utils.h"
#include "curator/stages/base.h"

namespace curator {

// Ports of upstream backends/ray_data/utils.py. get_actor_compute_strategy_for_stage also
// replicates the construction-time validation of ray 2.57.0's ActorPoolStrategy
// (upstream requires ray[data]>=2.57.0), since the Ray runtime is unavailable here; the
// construction itself stays with the Ray backend.

struct ActorPoolStrategyParams {
    bool fixed_size = false;  // size branch: num_workers() given and > 0
    long long min_size = 1;
    double max_size = 0.0;  // resolved; infinity when Ray would fall back to float("inf")
    long long initial_size = 1;
};

// get_actor_compute_strategy_for_stage(): sizing values come from the ray_stage_spec map as
// raw JSON fragments; absent keys use the upstream defaults (min_workers 1, max/initial unset).
// Throws std::invalid_argument with the wrapped upstream message
// ("Invalid Ray Data actor pool sizing for stage <name>: <ray ValueError>"), including ray's
// tuple-style str(ValueError(...)) rendering for the multi-argument cases.
ActorPoolStrategyParams actor_compute_strategy_for_stage(const std::string& stage_name,
                                                         bool has_num_workers,
                                                         long long num_workers,
                                                         const JsonMap& ray_stage_spec);

// is_actor_stage(): mirrors `type(stage).setup is not ProcessingStage.setup or (gpus > 0 and
// cpus > 0)`.
bool is_actor_stage(bool setup_overridden, const Resources& resources);

}  // namespace curator

#endif
