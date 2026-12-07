#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_RESOURCES_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_RESOURCES_H

#include <cstddef>
#include <string>
#include <utility>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace private_ {

// Ports of the pure pieces of upstream cosmos_xenna/pipelines/private/resources.py
// (cosmos-xenna v0.2.0). The Rust-backed shapes (WorkerShape/WorkerGroup), pynvml discovery and
// Ray cluster queries stay with their runtimes and are not ported.

// A parsed GPU UUID with the same acceptance rules as Python uuid.UUID(str): "urn:"/"uuid:"
// removals, brace stripping, hyphen removal, then Python int(hex, 16) semantics (whitespace,
// sign, "0x" prefix and PEP 515 underscores included) with the 128-bit range check. Equality and
// hashing follow the canonical lowercase 8-4-4-4-4 form, like Python's uuid.UUID.
struct Uuid {
    bool valid = false;
    std::string canonical;  // 36 lowercase hex chars with hyphens when valid
};

Uuid parse_python_uuid(const std::string& text);

// One token of a CUDA_VISIBLE_DEVICES string, mirroring parse_visible_cuda_devices():
// kIndex for int tokens, kUuid for full UUIDs, kPrefix for normalized short UUID prefixes.
struct VisibleDevice {
    enum Kind { kIndex, kUuid, kPrefix } kind;
    long long index = 0;
    Uuid uuid;
    std::string prefix;
};

// Returns false for a null input; throws std::invalid_argument with the upstream message
// "Invalid CUDA_VISIBLE_DEVICES token: <tok>" for malformed tokens.
bool parse_visible_cuda_devices(const std::string* cuda_visible_devices,
                                std::vector<VisibleDevice>* out);

struct GpuInfo {
    long long index = 0;
    std::string name;
    Uuid uuid;
};

// filter_gpus_by_cuda_visible_devices(): index set membership, full UUID equality, or
// str(uuid).startswith(prefix) for short prefixes. A null CUDA_VISIBLE_DEVICES returns the
// input unchanged.
std::vector<GpuInfo> filter_gpus_by_cuda_visible_devices(std::vector<GpuInfo> gpus,
                                                         const std::string* cuda_visible_devices);

// ResourceInfoFromRay / ResourceInfoFromNode inputs to _get_gpus/_get_cpu_count. `ray_cpus` is
// only honored when it is a float value (upstream isinstance(float) check), hence the flag.
struct ResourceInfoFromRay {
    std::string node_id;
    bool has_cpus = false;
    bool cpus_is_float = false;
    double cpus = 0.0;
    bool has_gpus = false;
    double gpus = 0.0;
};

struct ResourceInfoFromNode {
    std::string node_id;
    long long cpus = 0;
    std::vector<GpuInfo> gpus;
};

// _get_gpus(): GPUs sorted by hardware index, capped at Ray's reported count when set.
std::vector<GpuInfo> get_gpus(const ResourceInfoFromRay& from_ray, const ResourceInfoFromNode& from_node);

// _get_cpu_count(): the Ray-reported CPU count when it is a positive float, else the node count.
long long get_cpu_count(const ResourceInfoFromRay& from_ray, const ResourceInfoFromNode& from_node);

// PoolOfResources (attr-class port).
struct PoolOfResources {
    double cpus = 0.0;
    double gpus = 0.0;
};

PoolOfResources pool_add(const PoolOfResources& a, const PoolOfResources& b);
PoolOfResources pool_multiply_by(const PoolOfResources& pool, long long factor);

// Resources (attr-class port): to_dict() and to_pool() only.
struct Resources {
    double cpus = 0.0;
    double gpus = 0.0;
    bool is_spmd = false;
};

// The "cpu"/"gpu" dict rendered as ordered pairs, mirroring dict insertion order.
std::vector<std::pair<std::string, double>> resources_to_dict(const Resources& resources);
PoolOfResources resources_to_pool(const Resources& resources);

struct GpuResources {
    long long index = 0;
    Uuid uuid;
    double used_fraction = 0.0;
};

struct NodeResources {
    double used_cpus = 0.0;
    double total_cpus = 0.0;
    std::vector<GpuResources> gpus;
    bool has_name = false;
    std::string name;
};

// Ordered (node_id, resources) pairs mirror the upstream dict's insertion order, which matters
// for the floating-point accumulation order in total_pool().
struct ClusterResources {
    std::vector<std::pair<std::string, NodeResources>> nodes;
};

PoolOfResources cluster_total_pool(const ClusterResources& cluster);
std::size_t cluster_num_nodes(const ClusterResources& cluster);

// DistributedExecutionParams (attr-class port): env-var interop only.
struct DistributedExecutionParams {
    long long rank = 0;
    long long world_size = 0;
    long long local_rank = 0;
    std::string master_addr;
    long long master_port = 0;
};

// Mirrors from_env_vars(): missing keys raise std::out_of_range("'RANK'"-style message) and
// malformed integers raise std::invalid_argument with Python's int() message.
DistributedExecutionParams distributed_execution_params_from_env(
    const std::vector<std::pair<std::string, std::string>>& env_vars);

// to_env_var_dict() in insertion order (RANK, WORLD_SIZE, LOCAL_RANK, MASTER_ADDR, MASTER_PORT).
std::vector<std::pair<std::string, std::string>> distributed_execution_params_to_env(
    const DistributedExecutionParams& params);

// WorkerMetadata (attr-class port): make_dummy() and the distributed_execution_params property.
struct NcclRendevousParams {
    std::string master_addr;
    long long master_port = 0;
};

struct GpuAllocation {
    long long index = 0;
    double used_fraction = 0.0;
};

struct WorkerResources {
    std::string node;
    double cpus = 0.0;
    std::vector<GpuAllocation> gpus;
};

struct WorkerMetadata {
    std::string worker_id;
    std::string worker_group_id;
    WorkerResources allocation;
    bool should_set_cuda_visible_devices = false;
    bool has_world_size = false;
    long long world_size = 0;
    bool has_local_rank = false;
    long long local_rank = 0;
    bool has_rank = false;
    long long rank = 0;
    bool has_rendevous_params = false;
    NcclRendevousParams rendevous_params;
};

WorkerMetadata worker_metadata_make_dummy();

// Returns false when any of rank/world_size/local_rank/rendevous_params is None.
bool worker_metadata_distributed_execution_params(const WorkerMetadata& metadata,
                                                  DistributedExecutionParams* out);

}  // namespace private_
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif
