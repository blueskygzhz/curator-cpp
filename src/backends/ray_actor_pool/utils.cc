// Ports of the pure resource math of upstream backends/ray_actor_pool/utils.py.

#include "curator/backends/ray_actor_pool/utils.h"

#include "curator/backends/utils.h"

#include <algorithm>
#include <cmath>

namespace curator {

std::pair<double, double> available_actor_pool_resources(double available_cpus, double available_gpus,
                                                         double reserved_cpus, double reserved_gpus) {
    return {std::max(0.0, available_cpus - reserved_cpus),
            std::max(0.0, available_gpus - reserved_gpus)};
}

std::pair<double, double> update_resource_baseline(const std::pair<double, double>& resource_baseline,
                                                   const std::pair<double, double>& current_available) {
    return {std::max(resource_baseline.first, current_available.first),
            std::max(resource_baseline.second, current_available.second)};
}

long long calculate_optimal_actors_for_resources(const std::string& stage_name,
                                                 const Resources& resources, bool has_batch_size,
                                                 long long batch_size, long long num_tasks,
                                                 double available_cpus, double available_gpus,
                                                 bool has_num_workers, long long num_workers,
                                                 bool has_num_workers_per_node,
                                                 double num_workers_per_node, long long num_nodes,
                                                 std::string* warning) {
    // get_stage_num_workers_per_node(stage) then get_num_workers_for_nodes(...) for the
    // per-node request; requested_actors stays unset (None) without a per-node request.
    bool has_requested_actors = false;
    long long requested_actors = 0;
    if (has_num_workers_per_node) {
        const double per_node =
            validate_num_workers_per_node(true, num_workers_per_node, stage_name);
        requested_actors = get_num_workers_for_nodes(per_node, num_nodes, stage_name);
        has_requested_actors = true;
    }

    // _LARGE_INT = 2**31 - 1.
    const long long kLargeInt = 2147483647LL;
    // Python float floor division `available // per` == floor(available / per).
    const long long max_actors_cpu = resources.cpus > 0
        ? static_cast<long long>(std::floor(available_cpus / resources.cpus))
        : kLargeInt;
    const long long max_actors_gpu = resources.gpus > 0
        ? static_cast<long long>(std::floor(available_gpus / resources.gpus))
        : kLargeInt;
    const long long max_actors_resources = std::min(max_actors_cpu, max_actors_gpu);

    if (max_actors_resources == 0) {
        throw NoResourcesAvailableError("No resources available for stage " + stage_name + ".");
    }

    if (has_num_workers && num_workers > 0) {
        if (num_workers > max_actors_resources) {
            const std::string text = "Stage " + stage_name + " requires " +
                                     std::to_string(num_workers) +
                                     " actors from num_workers(), but only " +
                                     std::to_string(max_actors_resources) +
                                     " fit with available resources. Capping actor count to " +
                                     std::to_string(max_actors_resources) + ".";
            if (warning != nullptr) {
                *warning = text;
            }
            return max_actors_resources;
        }
        return num_workers;
    }

    if (has_requested_actors) {
        if (requested_actors > max_actors_resources) {
            const std::string text = "Stage " + stage_name + " requires " +
                                     std::to_string(requested_actors) +
                                     " actors from num_workers_per_node(), but only " +
                                     std::to_string(max_actors_resources) +
                                     " fit with available resources. Capping actor count to " +
                                     std::to_string(max_actors_resources) + ".";
            if (warning != nullptr) {
                *warning = text;
            }
            return max_actors_resources;
        }
        return requested_actors;
    }

    // math.ceil(num_tasks / batch_size) when batch_size is set and positive, else num_tasks.
    long long number_of_batches = num_tasks;
    if (has_batch_size && batch_size > 0) {
        number_of_batches =
            static_cast<long long>(std::ceil(static_cast<double>(num_tasks) /
                                             static_cast<double>(batch_size)));
    }
    const long long optimal_actors = std::min(number_of_batches, max_actors_resources);
    return num_tasks > 0 ? std::max(1LL, optimal_actors) : 0;
}

}  // namespace curator
