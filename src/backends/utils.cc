// Ports of the pure helpers of upstream backends/utils.py.

#include "curator/backends/utils.h"

#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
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
        out += detail::py_repr_string(items[i]);
    }
    out.push_back(']');
    return out;
}

}  // namespace

std::string py_float_repr(double value) {
    if (std::isnan(value)) {
        return "nan";
    }
    if (std::isinf(value)) {
        return value > 0 ? "inf" : "-inf";
    }
    if (value == 0.0) {
        return std::signbit(value) ? "-0.0" : "0.0";
    }
    const bool negative = value < 0;
    const double magnitude = negative ? -value : value;

    // Python repr(float) is the shortest correctly-rounded decimal that round-trips
    // (David Gay dtoa mode 0). Trying %g at increasing precision and keeping the first
    // result that strtod's back to the value yields the same digits; 17 significant
    // digits always suffice for IEEE-754 doubles.
    char buffer[40];
    int precision = 17;
    for (int p = 1; p <= 17; ++p) {
        std::snprintf(buffer, sizeof buffer, "%.*g", p, magnitude);
        if (std::strtod(buffer, nullptr) == magnitude) {
            precision = p;
            break;
        }
    }
    std::snprintf(buffer, sizeof buffer, "%.*g", precision, magnitude);
    const std::string g = buffer;

    // %g emits either "ddd[.ddd]" or "d[.ddd]e±XX"; the exponent is relative to the
    // first significant digit. Python renders fixed notation for 1e-4 <= |x| < 1e16
    // (exp10 in [-4, 15]) and scientific notation ("1e+16", "1.5e-05") outside.
    int exp10 = 0;
    std::string mantissa = g;
    const std::string::size_type epos = g.find_first_of("eE");
    if (epos != std::string::npos) {
        mantissa = g.substr(0, epos);
        exp10 = std::atoi(g.c_str() + epos + 1);
    }
    std::string digits;
    const std::string::size_type dot = mantissa.find('.');
    if (epos == std::string::npos && dot == std::string::npos) {
        digits = mantissa;
        exp10 = static_cast<int>(mantissa.size()) - 1;
    } else if (epos == std::string::npos && dot != std::string::npos && mantissa[0] == '0') {
        // "0.000ddd": exponent from the leading-zero run.
        const std::string::size_type first_sig = mantissa.find_first_not_of('0', dot + 1);
        exp10 = -static_cast<int>(first_sig - dot);
        digits = mantissa.substr(first_sig);
    } else {
        // "d[.ddd]" with an exponent, or "ddd.ddd" without one: the exponent counts
        // from the first mantissa digit either way.
        if (epos == std::string::npos) {
            exp10 = static_cast<int>(dot) - 1;
        }
        digits = dot == std::string::npos ? mantissa
                                          : mantissa.substr(0, dot) + mantissa.substr(dot + 1);
    }

    std::string out;
    if (exp10 >= -4 && exp10 <= 15) {
        if (exp10 >= 0) {
            const int int_digits = exp10 + 1;
            if (static_cast<int>(digits.size()) <= int_digits) {
                out = digits + std::string(int_digits - static_cast<int>(digits.size()), '0');
            } else {
                out = digits.substr(0, int_digits) + "." + digits.substr(int_digits);
            }
        } else {
            out = "0." + std::string(-exp10 - 1, '0') + digits;
        }
        if (out.find('.') == std::string::npos) {
            out += ".0";  // integral floats keep one decimal ("5.0")
        }
    } else {
        std::string scientific = digits.substr(0, 1);
        if (digits.size() > 1) {
            scientific += "." + digits.substr(1);
        }
        char exponent[8];
        std::snprintf(exponent, sizeof exponent, "%+03d", exp10);
        out = scientific + "e" + exponent;
    }
    return negative ? "-" + out : out;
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

// Exact numeric widening: int fragments parse as int64 (lossless in 80-bit long
// double) so 9007199254740993 != 9007199254740992.0 like Python; a parse through
// double would collapse both to 9007199254740992.0.
long double fragment_to_long_double(const std::string& f) {
    if (detail::fragment_is_int(f)) {
        return static_cast<long double>(detail::fragment_to_int(f));
    }
    return static_cast<long double>(std::strtod(f.c_str(), nullptr));
}

// Python == on decoded JSON values: numbers by value (1 == 1.0, True == 1) with
// long double so int64/float comparisons stay exact, strings decoded, containers
// recursively (dict comparison is order-insensitive, arrays ordered).
bool fragment_python_equal(const std::string& a, const std::string& b) {
    if (a == b) {
        return true;
    }
    const bool a_number = detail::fragment_is_number(a);
    const bool b_number = detail::fragment_is_number(b);
    const bool a_bool = a == "true" || a == "false";
    const bool b_bool = b == "true" || b == "false";
    if ((a_number || a_bool) && (b_number || b_bool)) {
        const long double va = a_bool ? (a == "true" ? 1.0L : 0.0L) : fragment_to_long_double(a);
        const long double vb = b_bool ? (b == "true" ? 1.0L : 0.0L) : fragment_to_long_double(b);
        return va == vb;
    }
    if (a_bool || b_bool || detail::fragment_is_string(a) || detail::fragment_is_string(b) ||
        detail::fragment_is_null(a) || detail::fragment_is_null(b)) {
        return false;
    }
    if (detail::fragment_is_object(a) && detail::fragment_is_object(b)) {
        const JsonMap ma = decode_json_object(a);
        const JsonMap mb = decode_json_object(b);
        if (ma.size() != mb.size()) {
            return false;
        }
        for (const auto& entry : ma) {
            const auto it = mb.find(entry.first);
            if (it == mb.end() || !fragment_python_equal(entry.second, it->second)) {
                return false;
            }
        }
        return true;
    }
    if (detail::fragment_is_array(a) && detail::fragment_is_array(b)) {
        const std::vector<std::string> ea = decode_json_array(a);
        const std::vector<std::string> eb = decode_json_array(b);
        if (ea.size() != eb.size()) {
            return false;
        }
        for (std::size_t i = 0; i < ea.size(); ++i) {
            if (!fragment_python_equal(ea[i], eb[i])) {
                return false;
            }
        }
        return true;
    }
    return false;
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
        if (it != merged.end() && !fragment_python_equal(it->second, entry.second)) {
            keys.push_back(entry.first);
        }
    }
    // Upstream sorts the overridden keys (bytewise UTF-8 order matches Python's code-point
    // order) before logging them.
    std::sort(keys.begin(), keys.end());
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
