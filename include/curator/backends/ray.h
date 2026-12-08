#ifndef CURATOR_BACKENDS_RAY_H
#define CURATOR_BACKENDS_RAY_H

// RayExecutor: the libray_api-backed executor backend — the C++ counterpart of
// upstream's Ray-driven executor (backends/ray_actor_pool/executor.py). Unlike the
// pure-helper ports in this directory, this header pulls in <ray/api.h>, whose
// prebuilt headers require C++17 (std::string_view); it can therefore only be
// compiled by the curator-ray-api targets (see src/ray_api/CMakeLists.txt), never
// by the C++11 curator library itself.
//
// The driver-facing flow mirrors backends/utils.py + the Ray scheduler:
//   * the executor configs are deep-merged in C++ (merge_executor_configs), the
//     env_vars override warning is emitted (warn_on_env_var_override), and
//     num_workers_per_node is validated (validate_num_workers_per_node)
//   * the merged runtime_env.env_vars become per-task environment, applied by the
//     worker inside the forked child before exec (never in the Ray worker itself)
//   * one Ray task is submitted per file partition; each task runs a single
//     curator-cpp invocation over the partition's files (one batch per partition,
//     matching upstream FilePartitioningStage / JsonlReaderStage batching)

#include <string>
#include <utility>
#include <vector>

namespace curator {

struct RayExecutorOptions {
    // GCS address as host:port ("ray://" prefix is stripped; an empty address
    // selects libray_api local mode). When empty, RAY_ADDRESS is consulted;
    // "auto" is rejected because libray_api needs a literal address.
    std::string address;
    // Executor config paths, mirrors upstream executor_config /
    // existing_executor_config (override deep-merged over base).
    std::string executor_config;
    std::string existing_executor_config;
    // JSON object of extra env vars, merged last (wins over config env_vars).
    std::string env_vars;
    bool verbose = false;
};

// File-partitioning strategies (upstream FilePartitioningStage semantics).
std::vector<std::vector<std::string>> partition_files_by_count(
    const std::vector<std::string>& files, std::size_t count);
// blocksize accepts suffixes b/kb/mb/gb/kib/mib/gib (upstream blocksize parsing).
std::vector<std::vector<std::string>> partition_files_by_size(std::vector<std::string> files,
                                                              long long blocksize);
long long parse_blocksize(const std::string& text);

class RayExecutor {
public:
    // Merges/validates the executor configs and builds the task environment;
    // does not touch the Ray runtime yet (call init()).
    explicit RayExecutor(const RayExecutorOptions& options);
    ~RayExecutor();

    // Connects to the cluster (or starts a local one for an empty address).
    // code_search_path is where Ray workers find libcurator-ray-worker.so.
    void init(const std::string& code_search_path);

    // Submits one task per partition, waits, and reports per-partition results on
    // stderr. Returns the number of failed partitions (0 = success).
    int run_partitions(const std::vector<std::vector<std::string>>& partitions,
                       const std::string& output_dir, const std::string& cpp_path,
                       const std::vector<std::string>& pipeline) const;

    // Merged per-task environment (config env_vars + --env-vars), exposed for
    // testing/diagnostics.
    const std::vector<std::pair<std::string, std::string>>& env() const { return env_; }

private:
    RayExecutorOptions options_;
    std::vector<std::pair<std::string, std::string>> env_;
    bool initialized_;
};

}  // namespace curator

#endif
