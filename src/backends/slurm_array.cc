// Port of the pure environment/sharding logic of upstream backends/slurm_array.py.

#include "curator/backends/slurm_array.h"

#include "detail/sha256.h"

#include <algorithm>
#include <climits>
#include <cstdlib>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>

#include "curator/python_semantics.h"
#include "curator/stages/detail/fragments.h"

namespace curator {
namespace {

// Python str.strip().lower(): the Unicode whitespace set and full case folding.
std::string trim_lower(const std::string& value) {
    std::size_t begin = 0;
    std::size_t end = value.size();
    while (begin < end) {
        std::size_t i = begin;
        if (!is_python_whitespace(next_utf8_code_point(value, i))) {
            break;
        }
        begin = i;
    }
    while (end > begin) {
        std::size_t start = end - 1;
        while (start > begin && (static_cast<unsigned char>(value[start]) & 0xC0) == 0x80) {
            --start;
        }
        std::size_t i = start;
        if (i >= end || !is_python_whitespace(next_utf8_code_point(value, i)) || i != end) {
            break;
        }
        end = start;
    }
    return python_lower(value.substr(begin, end - begin));
}

long long get_int_env_var(const char* env_var, const char* fallback_name, bool has_fallback,
                          bool has_default, long long default_value) {
    const char* resolved = env_var;
    const char* env_value = std::getenv(env_var);
    if (env_value == nullptr && has_fallback) {
        resolved = fallback_name;
        env_value = std::getenv(fallback_name);
    }
    if (env_value == nullptr) {
        if (has_default) {
            return default_value;
        }
        if (has_fallback) {
            throw std::invalid_argument(std::string("Environment variable ") + env_var + " (or " +
                                        fallback_name + ") is not set");
        }
        throw std::invalid_argument(std::string("Environment variable ") + env_var + " is not set");
    }
    long long value = 0;
    if (!parse_python_int(env_value, &value)) {
        // f"...got {env_value!r}": repr() picks double quotes around values that
        // contain a single quote but no double quote.
        throw std::invalid_argument(std::string("Environment variable ") + resolved +
                                    " must contain an integer, got " +
                                    detail::py_repr_string(env_value));
    }
    return value;
}

bool in_env(const char* name) { return std::getenv(name) != nullptr; }

}  // namespace

bool SlurmArrayConfig::from_env(SlurmArrayConfig& out) {
    const bool explicitly_configured = in_env(kSlurmArrayEnabledEnvVar);
    const char* raw_enabled = std::getenv(kSlurmArrayEnabledEnvVar);
    const std::string enabled = trim_lower(raw_enabled == nullptr ? "1" : raw_enabled);
    static const char* const true_values[] = {"1", "true", "yes", "on"};
    static const char* const false_values[] = {"0", "false", "no", "off"};
    const auto in_list = [](const char* const* list, std::size_t n, const std::string& value) {
        for (std::size_t i = 0; i < n; ++i) {
            if (value == list[i]) {
                return true;
            }
        }
        return false;
    };
    if (in_list(false_values, 4, enabled)) {
        return false;
    }
    if (!in_list(true_values, 4, enabled)) {
        throw std::invalid_argument("Environment variable NEMO_CURATOR_SLURM_ARRAY_ENABLED must be one of "
                                    "['0', '1', 'false', 'no', 'off', 'on', 'true', 'yes'], got " +
                                    detail::py_repr_string(enabled));
    }
    const bool has_shard_index = in_env(kSlurmArrayShardIndexEnvVar) || in_env("SLURM_ARRAY_TASK_ID");
    const bool has_total_shards = in_env(kSlurmArrayTotalShardsEnvVar) || in_env("SLURM_ARRAY_TASK_COUNT");
    if (!explicitly_configured && !has_shard_index && !has_total_shards) {
        return false;
    }
    out.shard_index = get_int_env_var(kSlurmArrayShardIndexEnvVar, "SLURM_ARRAY_TASK_ID", true, false, 0);
    out.total_shards = get_int_env_var(kSlurmArrayTotalShardsEnvVar, "SLURM_ARRAY_TASK_COUNT", true, false, 0);
    out.minimum_shard_index =
        get_int_env_var(kSlurmArrayMinimumShardIndexEnvVar, "", false, true, 0);
    return true;
}

void configure_slurm_array_source_filtering(long long shard_index, long long total_shards,
                                            long long minimum_shard_index) {
    setenv(kSlurmArrayEnabledEnvVar, "1", 1);
    setenv(kSlurmArrayShardIndexEnvVar, std::to_string(shard_index).c_str(), 1);
    setenv(kSlurmArrayTotalShardsEnvVar, std::to_string(total_shards).c_str(), 1);
    setenv(kSlurmArrayMinimumShardIndexEnvVar, std::to_string(minimum_shard_index).c_str(), 1);
}

bool resolve_slurm_array_config(bool is_source_stage, SlurmArrayConfig& out, std::string* warning) {
    if (!is_source_stage) {
        return false;
    }
    SlurmArrayConfig resolved;
    if (!SlurmArrayConfig::from_env(resolved)) {
        return false;
    }
    if (resolved.total_shards <= 0) {
        throw std::invalid_argument("total_shards must be greater than 0, got " +
                                    std::to_string(resolved.total_shards));
    }
    if (resolved.minimum_shard_index < 0) {
        throw std::invalid_argument("minimum_shard_index must be non-negative, got " +
                                    std::to_string(resolved.minimum_shard_index));
    }
    if (resolved.shard_index < 0) {
        throw std::invalid_argument("shard_index must be non-negative, got " +
                                    std::to_string(resolved.shard_index));
    }
    const long long min_assignable = resolved.minimum_shard_index;
    const long long max_assignable = resolved.minimum_shard_index + resolved.total_shards - 1;
    if (resolved.shard_index < min_assignable || resolved.shard_index > max_assignable) {
        std::string text = "shard_index=" + std::to_string(resolved.shard_index) +
                           " is outside the assignable shard range [" + std::to_string(min_assignable) +
                           ", " + std::to_string(max_assignable) +
                           "]. This task will not receive any source tasks.";
        if (warning != nullptr) {
            *warning = text;
        } else {
            std::cerr << text << '\n';
        }
    }
    out = resolved;
    return true;
}

bool is_slurm_array_driver_process() {
    const char* node_id = std::getenv("SLURM_NODEID");
    return node_id == nullptr || std::string(node_id) == "0";
}

std::vector<SlurmArrayRetrySubmission> build_slurm_array_retry_submissions(
    const SlurmArrayRetryPlan& plan, long long max_array_size) {
    // max_array_size < 0 mirrors upstream None; other non-positive values are rejected.
    if (max_array_size == 0 || max_array_size < -1) {
        throw std::invalid_argument("max_array_size must be greater than 0");
    }
    for (long long index : plan.shard_indices) {
        if (index < 0) {
            throw std::invalid_argument("Slurm array shard indices must be non-negative");
        }
    }
    std::vector<SlurmArrayRetrySubmission> submissions;
    if (plan.shard_indices.empty()) {
        return submissions;
    }
    if (max_array_size < 0) {
        SlurmArrayRetrySubmission submission;
        submission.array_indices = plan.shard_indices;
        submission.shard_index_offset = 0;
        submissions.push_back(std::move(submission));
        return submissions;
    }
    std::map<long long, std::vector<long long>> indices_by_offset;
    for (long long index : plan.shard_indices) {
        const long long offset = index / max_array_size * max_array_size;
        indices_by_offset[offset].push_back(index - offset);
    }
    for (const auto& entry : indices_by_offset) {
        SlurmArrayRetrySubmission submission;
        submission.array_indices = entry.second;
        submission.shard_index_offset = entry.first;
        submissions.push_back(std::move(submission));
    }
    return submissions;
}

long long slurm_array_shard_for_task(const std::string& task_id, const SlurmArrayConfig& slurm_array) {
    const std::string digest = detail::sha256_hex(task_id);
    unsigned long long prefix = 0;
    for (std::size_t i = 0; i < 16; ++i) {
        const char c = digest[i];
        const unsigned digit = c <= '9' ? static_cast<unsigned>(c - '0')
                                        : static_cast<unsigned>(c - 'a' + 10);
        prefix = (prefix << 4) | digit;
    }
    return static_cast<long long>(prefix % static_cast<unsigned long long>(slurm_array.total_shards)) +
           slurm_array.minimum_shard_index;
}

std::vector<const TaskBase*> filter_slurm_array_source_tasks(const std::vector<const TaskBase*>& tasks,
                                                             const SlurmArrayConfig* slurm_array,
                                                             const std::string& stage_name) {
    if (slurm_array == nullptr) {
        return tasks;
    }
    std::vector<std::string> nondeterministic;
    for (const TaskBase* task : tasks) {
        if (task->task_id().compare(0, 1, "r") == 0) {
            nondeterministic.push_back(task->task_id());
        }
    }
    if (!nondeterministic.empty()) {
        std::string message = "Slurm array source filtering requires deterministic task IDs, but stage " +
                              stage_name + " emitted ambiguous source task IDs: [";
        for (std::size_t i = 0; i < nondeterministic.size() && i < 5; ++i) {
            if (i != 0) {
                message += ", ";
            }
            message += "'" + nondeterministic[i] + "'";
        }
        message += "]";
        throw std::invalid_argument(message);
    }
    std::vector<const TaskBase*> assigned;
    for (const TaskBase* task : tasks) {
        if (slurm_array_shard_for_task(task->task_id(), *slurm_array) == slurm_array->shard_index) {
            assigned.push_back(task);
        }
    }
    return assigned;
}

std::string format_slurm_array_indices(std::vector<long long> indices) {
    for (long long index : indices) {
        if (index < 0) {
            throw std::invalid_argument("Slurm array indices must be non-negative integers");
        }
    }
    std::set<long long> unique(indices.begin(), indices.end());
    if (unique.empty()) {
        return "";
    }
    std::vector<std::string> ranges;
    long long range_start = *unique.begin();
    long long range_end = range_start;
    for (std::set<long long>::iterator it = ++unique.begin(); it != unique.end(); ++it) {
        const long long index = *it;
        if (index == range_end + 1) {
            range_end = index;
            continue;
        }
        ranges.push_back(range_start == range_end ? std::to_string(range_start)
                                                  : std::to_string(range_start) + "-" +
                                                        std::to_string(range_end));
        range_start = range_end = index;
    }
    ranges.push_back(range_start == range_end ? std::to_string(range_start)
                                              : std::to_string(range_start) + "-" +
                                                    std::to_string(range_end));
    std::string out;
    for (std::size_t i = 0; i < ranges.size(); ++i) {
        if (i != 0) {
            out.push_back(',');
        }
        out += ranges[i];
    }
    return out;
}

}  // namespace curator
