// RayExecutor: the libray_api-backed executor backend. Implements the Ray-side
// orchestration of the curator-ray-api driver: executor-config merge/validation
// (backends/utils.py logic), file partitioning (FilePartitioningStage semantics),
// and task-level submission — one Ray task per partition, each running one
// curator-cpp invocation in a forked child (see src/ray_api/ray_worker.cc).
//
// Only compiled into the curator-ray-api targets (C++17, see
// include/curator/backends/ray.h for why).

#include "curator/backends/ray.h"

#include "curator/backends/utils.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <ray/api.h>

#include "../ray_api/ray_task.h"  // ProcessPartition: shared driver/worker declaration

#include <sys/stat.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str());
    if (!in) {
        throw std::invalid_argument("cannot read config file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Executor-config env_vars -> ordered env pairs (--env-vars merged last upstream).
std::vector<std::pair<std::string, std::string>> merge_task_env(
    const JsonMap* base_config, const JsonMap* override_config, const std::string& env_vars) {
    const JsonMap merged = merge_executor_configs(base_config, override_config);

    warn_on_env_var_override(base_config, &merged);

    const auto nwpn = merged.find("num_workers_per_node");
    if (nwpn != merged.end() && nwpn->second != "null") {
        if (!detail::fragment_is_number(nwpn->second)) {
            throw std::invalid_argument(
                "num_workers_per_node for stage curator-ray-api must be a positive number.");
        }
        validate_num_workers_per_node(true, detail::fragment_to_double(nwpn->second),
                                      "curator-ray-api");
    }

    std::vector<std::pair<std::string, std::string>> env;
    const auto env_it = merged.find("runtime_env");
    if (env_it != merged.end() && detail::fragment_is_object(env_it->second)) {
        const JsonMap runtime_env = decode_json_object(env_it->second);
        const auto vars_it = runtime_env.find("env_vars");
        if (vars_it != runtime_env.end() && detail::fragment_is_object(vars_it->second)) {
            for (const auto& var : decode_json_object(vars_it->second)) {
                env.emplace_back(var.first, decode_json_string(var.second));
            }
        }
    }
    if (!env_vars.empty()) {
        // --env-vars JSON object, merged last (wins over config env_vars).
        for (const auto& var : decode_json_object(env_vars)) {
            env.emplace_back(var.first, decode_json_string(var.second));
        }
    }
    return env;
}

}  // namespace

std::vector<std::vector<std::string>> partition_files_by_count(
    const std::vector<std::string>& files, std::size_t count) {
    std::vector<std::vector<std::string>> partitions;
    for (std::size_t i = 0; i < files.size(); i += count) {
        partitions.push_back(std::vector<std::string>(
            files.begin() + static_cast<std::ptrdiff_t>(i),
            files.begin() +
                static_cast<std::ptrdiff_t>(std::min(i + count, files.size()))));
    }
    return partitions;
}

std::vector<std::vector<std::string>> partition_files_by_size(std::vector<std::string> files,
                                                              long long blocksize) {
    std::sort(files.begin(), files.end(), [](const std::string& a, const std::string& b) {
        struct stat sa, sb;
        const long long size_a = stat(a.c_str(), &sa) == 0 ? sa.st_size : 0;
        const long long size_b = stat(b.c_str(), &sb) == 0 ? sb.st_size : 0;
        return size_a < size_b;
    });
    std::vector<std::vector<std::string>> partitions;
    std::vector<std::string> current;
    long long current_size = 0;
    for (const auto& path : files) {
        struct stat info;
        const long long size = stat(path.c_str(), &info) == 0 ? info.st_size : 0;
        if (!current.empty() && current_size + size > blocksize) {
            partitions.push_back(current);
            current.clear();
            current_size = 0;
        }
        current.push_back(path);
        current_size += size;
    }
    if (!current.empty()) {
        partitions.push_back(current);
    }
    return partitions;
}

long long parse_blocksize(const std::string& text) {
    static const struct {
        const char* suffix;
        long long factor;
    } kSuffixes[] = {{"gib", 1LL << 30}, {"mib", 1LL << 20}, {"kib", 1LL << 10},
                     {"gb", 1000000000LL}, {"mb", 1000000LL}, {"kb", 1000LL},
                     {"b", 1}};
    std::string lower = text;
    std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
    for (const auto& entry : kSuffixes) {
        const std::string suffix = entry.suffix;
        if (lower.size() > suffix.size() &&
            lower.compare(lower.size() - suffix.size(), suffix.size(), suffix) == 0) {
            return static_cast<long long>(
                       std::atof(lower.substr(0, lower.size() - suffix.size()).c_str())) *
                   entry.factor;
        }
    }
    return std::atoll(lower.c_str());
}

RayExecutor::RayExecutor(const RayExecutorOptions& options)
    : options_(options), initialized_(false) {
    // Executor configs are processed here, in C++, against the ported
    // backends/utils.py logic (the same authority the other backends use).
    JsonMap base_config, override_config;
    const JsonMap* base_ptr = nullptr;
    const JsonMap* override_ptr = nullptr;
    if (!options_.existing_executor_config.empty()) {
        base_config = decode_json_object(read_file(options_.existing_executor_config));
        base_ptr = &base_config;
    }
    if (!options_.executor_config.empty()) {
        override_config = decode_json_object(read_file(options_.executor_config));
        override_ptr = &override_config;
    }
    env_ = merge_task_env(base_ptr, override_ptr, options_.env_vars);
}

RayExecutor::~RayExecutor() {
    if (initialized_) {
        ray::Shutdown();
    }
}

void RayExecutor::init(const std::string& code_search_path) {
    ray::RayConfig config;
    config.code_search_path = {code_search_path};

    // libray_api's config.address takes a literal host:port GCS address —
    // "auto" (the RAY_ADDRESS default) is not supported by that layer.
    std::string address = options_.address;
    if (address.empty()) {
        const char* from_env = std::getenv("RAY_ADDRESS");
        if (from_env != nullptr) {
            address = from_env;
        }
    }
    if (!address.empty()) {
        const std::string prefix = "ray://";
        if (address.compare(0, prefix.size(), prefix) == 0) {
            address = address.substr(prefix.size());
        }
        if (address == "auto") {
            throw std::invalid_argument(
                "RAY_ADDRESS=auto is not supported by libray_api; "
                "pass an explicit address (host:port)");
        }
        config.address = address;
    }

    // Only the program name is forwarded: libray_api's absl flags would reject
    // the embedding driver's own command-line options.
    const char* ray_argv[] = {"curator-ray-api", nullptr};
    ray::Init(config, 1, const_cast<char**>(ray_argv));
    initialized_ = true;
}

int RayExecutor::run_partitions(const std::vector<std::vector<std::string>>& partitions,
                                const std::string& output_dir, const std::string& cpp_path,
                                const std::vector<std::string>& pipeline) const {
    std::vector<ray::ObjectRef<std::string>> futures;
    for (std::size_t index = 0; index < partitions.size(); ++index) {
        char name[64];
        std::snprintf(name, sizeof name, "part-%05zu.jsonl", index);
        futures.push_back(ray::Task(ProcessPartition)
                              .Remote(partitions[index], output_dir + "/" + name, cpp_path,
                                      pipeline, env_, options_.verbose));
    }
    const auto results = ray::Get(futures);

    int failures = 0;
    for (std::size_t index = 0; index < results.size(); ++index) {
        if (!results[index]) {
            std::cerr << "FAILED " << index << ": task returned no value\n";
            ++failures;
            continue;
        }
        const std::string& result = *results[index];
        if (result.compare(0, 3, "OK ") == 0 || result == "OK") {
            if (options_.verbose) {
                std::cerr << "curator-ray-api: partition " << index << " " << result << "\n";
            }
            continue;
        }
        std::cerr << "FAILED partition " << index << ": " << result << "\n";
        ++failures;
    }
    if (failures != 0) {
        std::cerr << "curator-ray-api: " << failures << "/" << partitions.size()
                  << " partitions failed\n";
    }
    return failures;
}

}  // namespace curator
