// Ports of upstream backends/ray_data/utils.py, including the construction-time validation of
// ray 2.57.0's ActorPoolStrategy (see include/curator/backends/ray_data/utils.h).

#include "curator/backends/ray_data/utils.h"

#include <limits>
#include <stdexcept>

namespace curator {
namespace {

long long parse_int_fragment(const std::string& fragment, const char* key) {
    std::size_t begin = 0;
    while (begin < fragment.size() &&
           (fragment[begin] == ' ' || fragment[begin] == '\t')) {
        ++begin;
    }
    std::size_t end = fragment.size();
    while (end > begin &&
           (fragment[end - 1] == ' ' || fragment[end - 1] == '\t')) {
        --end;
    }
    bool negative = false;
    if (begin < end && (fragment[begin] == '+' || fragment[begin] == '-')) {
        negative = fragment[begin] == '-';
        ++begin;
    }
    if (begin >= end) {
        throw std::invalid_argument(std::string("ray_stage_spec ") + key +
                                    " must be an integer");
    }
    long long value = 0;
    for (std::size_t i = begin; i < end; ++i) {
        const char c = fragment[i];
        if (c < '0' || c > '9') {
            throw std::invalid_argument(std::string("ray_stage_spec ") + key +
                                        " must be an integer");
        }
        value = value * 10 + (c - '0');
    }
    return negative ? -value : value;
}

[[noreturn]] void fail_strategy(const std::string& stage_name, const std::string& ray_error) {
    throw std::invalid_argument("Invalid Ray Data actor pool sizing for stage " + stage_name +
                                ": " + ray_error);
}

}  // namespace

ActorPoolStrategyParams actor_compute_strategy_for_stage(const std::string& stage_name,
                                                         bool has_num_workers,
                                                         long long num_workers,
                                                         const JsonMap& ray_stage_spec) {
    if (has_num_workers && num_workers > 0) {
        // ActorPoolStrategy(size=num_workers): ray's "size must be >= 1" check is unreachable
        // here because num_workers > 0; ray sets min/max/initial all to size.
        ActorPoolStrategyParams params;
        params.fixed_size = true;
        params.min_size = num_workers;
        params.max_size = static_cast<double>(num_workers);
        params.initial_size = num_workers;
        return params;
    }

    // ray_stage_spec.get(RayStageSpecKeys.X, default); enum values are the plain strings.
    long long min_size = 1;
    bool has_max = false;
    long long max_size = 0;
    bool has_initial = false;
    long long initial_size = 0;
    const auto min_it = ray_stage_spec.find(ray_stage_spec_keys::kMinWorkers);
    if (min_it != ray_stage_spec.end()) {
        min_size = parse_int_fragment(min_it->second, ray_stage_spec_keys::kMinWorkers);
    }
    const auto max_it = ray_stage_spec.find(ray_stage_spec_keys::kMaxWorkers);
    if (max_it != ray_stage_spec.end()) {
        has_max = true;
        max_size = parse_int_fragment(max_it->second, ray_stage_spec_keys::kMaxWorkers);
    }
    const auto initial_it = ray_stage_spec.find(ray_stage_spec_keys::kInitialWorkers);
    if (initial_it != ray_stage_spec.end()) {
        has_initial = true;
        initial_size = parse_int_fragment(initial_it->second, ray_stage_spec_keys::kInitialWorkers);
    }

    // ray 2.57.0 ActorPoolStrategy.__init__(min_size=..., max_size=..., initial_size=...).
    if (min_size < 1) {
        fail_strategy(stage_name, "('min_size must be >= 1', " + std::to_string(min_size) + ")");
    }
    const double resolved_min = static_cast<double>(min_size);  // min_size or 1
    double resolved_max;
    if (has_max) {
        if (min_size > max_size) {
            fail_strategy(stage_name, "('min_size must be <= max_size', " + std::to_string(min_size) +
                                          ", " + std::to_string(max_size) + ")");
        }
        resolved_max = static_cast<double>(max_size);
    } else {
        resolved_max = std::numeric_limits<double>::infinity();
    }
    if (has_initial) {
        if (initial_size < resolved_min) {
            // ray interpolates its (integral) self.min_size.
            fail_strategy(stage_name, "initial_size (" + std::to_string(initial_size) +
                                          ") must be >= min_size (" + std::to_string(min_size) +
                                          ")");
        }
        if (has_max && initial_size > max_size) {
            fail_strategy(stage_name, "initial_size (" + std::to_string(initial_size) +
                                          ") must be <= max_size (" + std::to_string(max_size) + ")");
        }
    }

    ActorPoolStrategyParams params;
    params.fixed_size = false;
    params.min_size = min_size;
    params.max_size = resolved_max;
    // self.initial_size = initial_size or self.min_size
    params.initial_size = has_initial && initial_size != 0 ? initial_size : min_size;
    return params;
}

bool is_actor_stage(bool setup_overridden, const Resources& resources) {
    const bool has_gpu_and_cpu = resources.gpus > 0 && resources.cpus > 0;
    return setup_overridden || has_gpu_and_cpu;
}

}  // namespace curator
