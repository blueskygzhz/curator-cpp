// Ports of the pure configuration logic of upstream backends/xenna/executor.py.

#include "curator/backends/xenna/executor.h"

#include "curator/stages/detail/fragments.h"

#include <cstdlib>
#include <stdexcept>

namespace curator {
namespace {

double fragment_to_double(const std::string& fragment) {
    return std::strtod(fragment.c_str(), nullptr);
}

}  // namespace

const JsonMap& xenna_default_pipeline_config() {
    static const JsonMap defaults = {{"autoscale_interval_s", "180"},
                                     {"cpu_allocation_percentage", "0.95"},
                                     {"execution_mode", "\"streaming\""},
                                     {"ignore_failures", "false"},
                                     {"logging_interval", "60"}};
    return defaults;
}

void validate_xenna_executor_config(bool ignore_head_node) {
    if (ignore_head_node) {
        throw std::invalid_argument(
            "ignore_head_node is not supported by XennaExecutor. Use RayDataExecutor or "
            "RayActorPoolExecutor instead.");
    }
}

std::string xenna_pipeline_config(const JsonMap* config, const std::string& key) {
    if (config != nullptr) {
        const auto it = config->find(key);
        if (it != config->end()) {
            return it->second;
        }
    }
    const JsonMap& defaults = xenna_default_pipeline_config();
    const auto it = defaults.find(key);
    return it != defaults.end() ? it->second : "null";
}

XennaStageSizing validate_xenna_stage_sizing(const std::string& stage_name,
                                             const JsonMap& xenna_stage_spec, bool has_num_workers,
                                             long long num_workers,
                                             bool has_method_num_workers_per_node,
                                             double method_num_workers_per_node) {
    if (xenna_stage_spec.count("num_workers") != 0) {
        throw std::invalid_argument("Stage " + stage_name +
                                    " sets num_workers in xenna_stage_spec(). Use num_workers() "
                                    "instead.");
    }
    // get_stage_num_workers_per_node(stage): validates the method value first.
    if (has_method_num_workers_per_node) {
        validate_num_workers_per_node(true, method_num_workers_per_node, stage_name);
    }
    bool has_legacy = false;
    double legacy = 0.0;
    const auto legacy_it = xenna_stage_spec.find("num_workers_per_node");
    if (legacy_it != xenna_stage_spec.end() && legacy_it->second != "null") {
        // validate_num_workers_per_node rejects non-numbers with a TypeError message;
        // null means the key is unset upstream.
        if (!detail::fragment_is_number(legacy_it->second)) {
            throw std::invalid_argument("num_workers_per_node for stage " + stage_name +
                                        " must be a positive number.");
        }
        legacy = validate_num_workers_per_node(true, fragment_to_double(legacy_it->second),
                                               stage_name);
        has_legacy = true;
    }
    if (has_method_num_workers_per_node && has_legacy) {
        throw std::invalid_argument("Stage " + stage_name +
                                    " sets both num_workers_per_node() and "
                                    "xenna_stage_spec()['num_workers_per_node']. Use only one "
                                    "worker sizing option.");
    }
    const bool has_per_node = has_method_num_workers_per_node || has_legacy;
    const double per_node = has_method_num_workers_per_node ? method_num_workers_per_node : legacy;
    if (has_num_workers && has_per_node) {
        throw std::invalid_argument("Stage " + stage_name +
                                    " sets both num_workers() and num_workers_per_node. Use only "
                                    "one worker sizing option.");
    }
    XennaStageSizing sizing;
    sizing.has_num_workers = has_num_workers;
    sizing.num_workers = num_workers;
    sizing.has_num_workers_per_node = has_per_node;
    sizing.num_workers_per_node = per_node;
    return sizing;
}

}  // namespace curator
