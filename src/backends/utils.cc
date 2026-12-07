// Ports of the pure helpers of upstream backends/utils.py.

#include "curator/backends/utils.h"

#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <cmath>
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

bool is_json_object_fragment(const std::string& fragment) {
    std::size_t begin = 0;
    while (begin < fragment.size() &&
           (fragment[begin] == ' ' || fragment[begin] == '\t' || fragment[begin] == '\n' ||
            fragment[begin] == '\r')) {
        ++begin;
    }
    return begin < fragment.size() && fragment[begin] == '{';
}

std::string encode_json_object(const JsonMap& map) {
    std::string out = "{";
    bool first = true;
    for (const auto& entry : map) {
        if (!first) {
            out.push_back(',');
        }
        first = false;
        out += encode_json_string(entry.first);
        out.push_back(':');
        out += entry.second;
    }
    out.push_back('}');
    return out;
}

// Extracts the nested object at `outer_key`/`inner_key`, or an empty map when absent or not an
// object (upstream would AttributeError on a non-dict runtime_env; that case is unrepresentable
// for valid configs).
JsonMap nested_object(const JsonMap* config, const char* outer_key, const char* inner_key) {
    if (config == nullptr) {
        return JsonMap();
    }
    const auto outer = config->find(outer_key);
    if (outer == config->end() || !is_json_object_fragment(outer->second)) {
        return JsonMap();
    }
    const JsonMap middle = decode_json_object(outer->second);
    const auto inner = middle.find(inner_key);
    if (inner == middle.end() || !is_json_object_fragment(inner->second)) {
        return JsonMap();
    }
    return decode_json_object(inner->second);
}

std::string py_list_repr(const std::vector<std::string>& items) {
    std::string out = "[";
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i != 0) {
            out += ", ";
        }
        out.push_back('\'');
        out += items[i];  // test data never needs repr() escaping
        out.push_back('\'');
    }
    out.push_back(']');
    return out;
}

}  // namespace

std::string py_float_repr(double value) {
    std::ostringstream out;
    if (std::isfinite(value) && std::floor(value) == value &&
        value <= 9.0e15 && value >= -9.0e15) {
        out.precision(15);
        out << value;
        std::string text = out.str();
        if (text.find_first_of(".eE") == std::string::npos) {
            text += ".0";
        }
        return text;
    }
    out.precision(15);
    out << value;
    return out.str();
}

JsonMap merge_executor_configs(const JsonMap* base_config, const JsonMap* override_config) {
    if (base_config == nullptr && override_config == nullptr) {
        return JsonMap();
    }
    if (base_config == nullptr) {
        return *override_config;
    }
    if (override_config == nullptr) {
        return *base_config;
    }
    JsonMap merged = *base_config;
    for (const auto& entry : *override_config) {
        const std::string& key = entry.first;
        const std::string& value = entry.second;
        const auto existing = merged.find(key);
        if (is_json_object_fragment(value) && existing != merged.end() &&
            is_json_object_fragment(existing->second)) {
            JsonMap sub_base = decode_json_object(existing->second);
            JsonMap sub_override = decode_json_object(value);
            const JsonMap sub_merged = merge_executor_configs(&sub_base, &sub_override);
            merged[key] = encode_json_object(sub_merged);
        } else {
            merged[key] = value;
        }
    }
    return merged;
}

std::vector<std::string> overridden_env_vars(const JsonMap* existing_config,
                                             const JsonMap* merged_config) {
    const JsonMap existing = nested_object(existing_config, "runtime_env", "env_vars");
    const JsonMap merged = nested_object(merged_config, "runtime_env", "env_vars");
    if (existing.empty() || merged.empty()) {
        return {};
    }
    std::vector<std::string> keys;
    for (const auto& entry : existing) {
        const auto it = merged.find(entry.first);
        if (it != merged.end() && it->second != entry.second) {
            keys.push_back(entry.first);
        }
    }
    return keys;
}

void warn_on_env_var_override(const JsonMap* existing_config, const JsonMap* merged_config,
                              std::string* warning) {
    const std::vector<std::string> keys = overridden_env_vars(existing_config, merged_config);
    if (keys.empty()) {
        return;
    }
    const std::string text =
        "Merged executor configuration overrides env_vars " + py_list_repr(keys) +
        " from the supplied executor. Update the executor configuration before running if this is "
        "unintended.";
    if (warning != nullptr) {
        *warning = text;
    } else {
        std::cerr << text << '\n';
    }
}

std::vector<std::string> actor_pool_sizing_keys() {
    return {ray_stage_spec_keys::kMinWorkers, ray_stage_spec_keys::kMaxWorkers,
            ray_stage_spec_keys::kInitialWorkers};
}

std::vector<std::string> get_configured_actor_pool_sizing_keys(
    const std::vector<std::string>& ray_stage_spec_keys) {
    // ACTOR_POOL_SIZING_KEYS order; upstream intersects against a set, so input order is dropped.
    std::vector<std::string> configured;
    for (const auto& key : actor_pool_sizing_keys()) {
        if (std::find(ray_stage_spec_keys.begin(), ray_stage_spec_keys.end(), key) !=
            ray_stage_spec_keys.end()) {
            configured.push_back(key);
        }
    }
    return configured;
}

double validate_num_workers_per_node(bool has_value, double value, const std::string& stage_name) {
    if (!has_value) {
        return value;
    }
    if (value <= 0 || !std::isfinite(value)) {
        throw std::invalid_argument("num_workers_per_node for stage " + stage_name +
                                    " must be finite and > 0.");
    }
    return value;
}

long long get_num_workers_for_nodes(double num_workers_per_node, long long node_count,
                                    const std::string& stage_name) {
    const double total = num_workers_per_node * static_cast<double>(node_count);
    if (!std::isfinite(total)) {
        throw std::invalid_argument("num_workers_per_node for stage " + stage_name +
                                    " is too large for " + std::to_string(node_count) + " nodes.");
    }
    return std::max(1LL, static_cast<long long>(std::ceil(total)));
}

void validate_worker_sizing(const std::string& stage_name, bool has_num_workers,
                            bool has_num_workers_per_node,
                            const std::vector<std::string>& configured_sizing_keys) {
    std::vector<std::string> configured;
    if (has_num_workers) {
        configured.push_back("num_workers()");
    }
    if (has_num_workers_per_node) {
        configured.push_back("num_workers_per_node()");
    }
    if (!configured_sizing_keys.empty()) {
        configured.push_back("actor-pool sizing keys (min/max/initial_workers)");
    }
    if (configured.size() > 1) {
        std::string list;
        for (std::size_t i = 0; i < configured.size(); ++i) {
            if (i != 0) {
                list += ", ";
            }
            list += configured[i];
        }
        throw std::invalid_argument("Stage " + stage_name +
                                    " sets multiple worker-sizing options (" + list +
                                    "); use only one of num_workers, num_workers_per_node, or "
                                    "actor-pool sizing keys.");
    }
}

}  // namespace curator
