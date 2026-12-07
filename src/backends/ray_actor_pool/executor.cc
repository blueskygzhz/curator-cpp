// Ports of the pure helpers of upstream backends/ray_actor_pool/executor.py.

#include "curator/backends/ray_actor_pool/executor.h"

#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <algorithm>
#include <iostream>
#include <stdexcept>

namespace curator {
namespace {

const char* const kNoCudaVisibleDevices = "RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES";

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

// Python truthiness of a JSON scalar fragment (used for spec flags like is_raft_actor):
// zero-valued numbers of any spelling (0, -0.0, 0e0) and empty containers are falsy.
bool fragment_truthy(const std::string& fragment) {
    if (fragment == "null" || fragment == "false") {
        return false;
    }
    if (fragment == "true") {
        return true;
    }
    if (detail::fragment_is_string(fragment)) {
        return fragment.size() > 2;
    }
    if (fragment == "[]" || fragment == "{}") {
        return false;
    }
    if (detail::fragment_is_number(fragment)) {
        return detail::fragment_to_double(fragment) != 0.0;
    }
    return true;  // non-empty containers
}

}  // namespace

JsonMap parse_runtime_env(const JsonMap& runtime_env, std::string* warning) {
    JsonMap result = runtime_env;
    JsonMap env_vars;
    const auto existing = result.find("env_vars");
    if (existing == result.end()) {
        env_vars = JsonMap();
    } else {
        if (!is_json_object_fragment(existing->second)) {
            throw std::invalid_argument("runtime_env env_vars must be a JSON object");
        }
        env_vars = decode_json_object(existing->second);
    }
    if (env_vars.count(kNoCudaVisibleDevices) != 0) {
        const std::string text = std::string(kNoCudaVisibleDevices) +
                                 " is already set in the runtime env for RayActorPool. Overriding "
                                 "it to be empty.";
        if (warning != nullptr) {
            *warning = text;
        } else {
            std::cerr << text << '\n';
        }
    }
    env_vars[kNoCudaVisibleDevices] = encode_json_string("");
    result["env_vars"] = encode_json_object(env_vars);
    return result;
}

JsonMap actor_options(const Resources& resources, bool has_num_workers_per_node) {
    JsonMap options;
    options["num_cpus"] = py_float_repr(resources.cpus);
    options["num_gpus"] = py_float_repr(resources.gpus);
    if (has_num_workers_per_node) {
        options["scheduling_strategy"] = encode_json_string("SPREAD");
    }
    return options;
}

JsonMap validate_stage_spec(const std::string& stage_name, const JsonMap& ray_stage_spec) {
    const auto use_task_weights = ray_stage_spec.find(ray_stage_spec_keys::kUseTaskWeights);
    if (use_task_weights != ray_stage_spec.end()) {
        const auto is_raft = ray_stage_spec.find(ray_stage_spec_keys::kIsRaftActor);
        const bool raft = is_raft != ray_stage_spec.end() && fragment_truthy(is_raft->second);
        if (!raft) {
            throw std::runtime_error("Stage " + stage_name +
                                     " sets use_task_weights but is not a RAFT stage");
        }
    }
    return ray_stage_spec;
}

std::vector<std::vector<long long>> generate_task_batches(long long num_tasks, bool has_batch_size,
                                                          long long batch_size,
                                                          bool has_num_output_tasks,
                                                          long long num_output_tasks,
                                                          const std::vector<long long>& task_weights) {
    const bool has_weights = !task_weights.empty();
    if (!has_batch_size && !has_num_output_tasks) {
        throw std::invalid_argument("Either batch_size or num_output_tasks must be provided");
    }
    if (has_batch_size && has_num_output_tasks) {
        throw std::invalid_argument(
            "Either batch_size or num_output_tasks must be provided but not both");
    }

    if (has_num_output_tasks) {
        if (has_weights) {
            if (static_cast<long long>(task_weights.size()) != num_tasks) {
                throw std::invalid_argument("task_weights must have the same length as tasks");
            }
            const long long num_batches = std::min(num_output_tasks, num_tasks);
            if (num_batches <= 0 && num_tasks > 0) {
                // min(range(0)) raises in Python.
                throw std::invalid_argument("min() arg is an empty sequence");
            }
            std::vector<std::vector<long long>> batches(static_cast<std::size_t>(num_batches));
            std::vector<long long> batch_weights(static_cast<std::size_t>(num_batches), 0);
            // Python's sorted(..., reverse=True) is stable: equal weights keep input order.
            std::vector<long long> order(static_cast<std::size_t>(num_tasks));
            for (long long i = 0; i < num_tasks; ++i) {
                order[static_cast<std::size_t>(i)] = i;
            }
            std::stable_sort(order.begin(), order.end(),
                             [&](long long a, long long b) {
                                 return task_weights[static_cast<std::size_t>(a)] >
                                        task_weights[static_cast<std::size_t>(b)];
                             });
            for (const long long task : order) {
                long long best = 0;
                for (long long j = 1; j < num_batches; ++j) {
                    const long long best_weight = batch_weights[static_cast<std::size_t>(best)];
                    const long long weight = batch_weights[static_cast<std::size_t>(j)];
                    const long long best_len =
                        static_cast<long long>(batches[static_cast<std::size_t>(best)].size());
                    const long long len = static_cast<long long>(batches[static_cast<std::size_t>(j)].size());
                    if (weight < best_weight || (weight == best_weight && len < best_len)) {
                        best = j;
                    }
                }
                batches[static_cast<std::size_t>(best)].push_back(task);
                batch_weights[static_cast<std::size_t>(best)] +=
                    task_weights[static_cast<std::size_t>(task)];
            }
            return batches;
        }

        if (num_output_tasks <= 0) {
            throw std::invalid_argument("number sections must be larger than 0.");
        }
        // numpy.array_split: the first num_tasks % n batches carry one extra item; empty batches
        // are dropped by the upstream list comprehension.
        const long long n = num_output_tasks;
        const long long base = num_tasks / n;
        const long long extra = num_tasks % n;
        std::vector<std::vector<long long>> batches;
        long long index = 0;
        for (long long i = 0; i < n; ++i) {
            const long long size = base + (i < extra ? 1 : 0);
            if (size <= 0) {
                continue;
            }
            std::vector<long long> batch;
            for (long long j = 0; j < size; ++j) {
                batch.push_back(index++);
            }
            batches.push_back(std::move(batch));
        }
        return batches;
    }

    if (batch_size == 0) {
        throw std::invalid_argument("range() arg 3 must not be zero");
    }
    std::vector<std::vector<long long>> batches;
    if (batch_size < 0) {
        // range(0, num_tasks, negative) is empty upstream.
        return batches;
    }
    for (long long i = 0; i < num_tasks; i += batch_size) {
        const long long end = std::min(i + batch_size, num_tasks);
        std::vector<long long> batch;
        for (long long j = i; j < end; ++j) {
            batch.push_back(j);
        }
        batches.push_back(std::move(batch));
    }
    return batches;
}

}  // namespace curator
