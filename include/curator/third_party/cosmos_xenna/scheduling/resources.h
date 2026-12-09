#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_RESOURCES_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_RESOURCES_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/resources.rs, everything before its
// #[cfg(test)] module. The tests are in tests/cosmos_xenna_resources_test.cc.
//
// Ported (same names as the Rust items, unless noted):
//   Resources, ShapeError, WorkerShape (+ CpuOnly, FractionalGpu, WholeNumberedGpu, SpmdNodeMultiple,
//   SpmdSmallerThanNodeResources), PoolOfResources, GpuResources, GpuAllocation, WorkerResources,
//   WorkerGroupResources, NodeResources, ClusterResources, AllocationError, Worker, WorkerGroup, NodeInfo,
//   and the FixedUtil alias (curator::cosmos_xenna::utils::FixedUtil, from utils/fixed.h).
//   All FixedUtil arithmetic goes through FixedUtil; float values are f32 as in Rust.
//
// Not ported:
//   * pyo3: #[pyclass], #[pymethods], #[pyo3(get, set)], #[new], #[staticmethod], #[getter],
//     impl From<..> for PyErr, register_module, ImportablePyModuleBuilder. The py_new constructors take
//     f32 and convert with FixedUtil::from_num; the C++ constructors take FixedUtil, so callers convert.
//   * Python dunders (__repr__, __str__, __getnewargs__), and the #[getter] accessors get_cpus,
//     get_used_fraction, get_num_cpus, get_num_gpus (use the fields or to_pool()).
//   * serde: Serialize/Deserialize derives and serialize()/deserialize() (JSON) on Worker, WorkerGroup,
//     WorkerShape.
//   * comfy_table: make_detailed_utilization_table() returns a plain ASCII table with the same rows and
//     the same bar chart, without UTF8_FULL preset or dynamic terminal-width wrapping.
//   * Debug formatting: ShapeError and AllocationError messages reproduce the thiserror text; the
//     embedded {:?} values use a Debug-like float format (decimal, shortest round-trip, ".0" suffix).
//
// Error model:
//   * Rust Result<T, E>: the function returns T and throws ShapeError or AllocationError (std::exception).
//   * Rust Option<String>: a std::string plus a has_name flag (false is None).
//   * Rust panics (unwrap/expect on a missing key or index, remainder by zero): std::logic_error.
//     FixedUtil division by zero throws std::domain_error (see utils/fixed.h).
//   * HashMap<String, _>: std::map, so iteration is ordered by node id.
//   * uuid::Uuid: the Uuid struct below (16 bytes, random v4 from new_v4, canonical text).
//
// Behaviour notes (kept from the Rust code, see resources.cc):
//   * ClusterResources::num_used_gpus() returns the total GPU count, as the Rust function does.
//   * NodeResources::allocate/can_allocate check each GPU allocation of a worker against the node's current
//     fraction, not the running sum, so two entries on one GPU are checked separately.
//   * calc_most_common_num_gpus_per_node() breaks ties toward the larger GPU count. The Rust HashMap has
//     no defined order here, so any tie-break is one valid Rust outcome.

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/utils/fixed.h"

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

using FixedUtil = utils::FixedUtil;

struct ClusterResources;

// Represents the resources required by a worker or available on a node (reporting only; no node/GPU
// boundaries).
struct PoolOfResources {
    float cpus = 0.0f;  // Number of CPUs (can be fractional)
    float gpus = 0.0f;  // Number of GPUs (can be fractional)

    PoolOfResources() = default;
    PoolOfResources(float num_cpus, float num_gpus) : cpus(num_cpus), gpus(num_gpus) {}

    bool operator==(const PoolOfResources& other) const { return cpus == other.cpus && gpus == other.gpus; }
    bool operator!=(const PoolOfResources& other) const { return !(*this == other); }

    float total_num() const;
    PoolOfResources multiply_by(float factor) const;
    PoolOfResources add(const PoolOfResources& other) const;
    PoolOfResources sub(const PoolOfResources& other) const;
    // Component-wise division; a component whose divisor is 0 gives 0.
    PoolOfResources div(const PoolOfResources& other) const;
    bool contains(const PoolOfResources& other) const;
    std::map<std::string, float> to_dict() const;
};

// A shape which only requires a certain number of CPUs.
struct CpuOnly {
    FixedUtil num_cpus;

    CpuOnly() = default;
    explicit CpuOnly(FixedUtil cpus) : num_cpus(cpus) {}
    bool operator==(const CpuOnly& other) const { return num_cpus == other.num_cpus; }
};

// A shape which requires a fraction of a GPU (0 < gpu_fraction < 1), plus CPUs.
struct FractionalGpu {
    FixedUtil gpu_fraction;
    FixedUtil num_cpus;

    FractionalGpu() = default;
    FractionalGpu(FixedUtil fraction, FixedUtil cpus) : gpu_fraction(fraction), num_cpus(cpus) {}
    bool operator==(const FractionalGpu& other) const {
        return gpu_fraction == other.gpu_fraction && num_cpus == other.num_cpus;
    }
};

// A shape which requires a whole number of GPUs, plus CPUs.
struct WholeNumberedGpu {
    std::uint8_t num_gpus = 0;
    FixedUtil num_cpus;

    WholeNumberedGpu() = default;
    WholeNumberedGpu(std::uint8_t gpus, FixedUtil cpus) : num_gpus(gpus), num_cpus(cpus) {}
    bool operator==(const WholeNumberedGpu& other) const {
        return num_gpus == other.num_gpus && num_cpus == other.num_cpus;
    }
};

struct SpmdNodeMultiple {
    std::uint16_t num_gpu_actors_in_group = 0;
    FixedUtil num_cpus_per_actor;
    std::uint8_t num_gpus_in_node = 0;

    SpmdNodeMultiple() = default;
    SpmdNodeMultiple(std::uint16_t actors, FixedUtil cpus_per_actor, std::uint8_t gpus_in_node)
        : num_gpu_actors_in_group(actors), num_cpus_per_actor(cpus_per_actor), num_gpus_in_node(gpus_in_node) {}
    bool operator==(const SpmdNodeMultiple& other) const {
        return num_gpu_actors_in_group == other.num_gpu_actors_in_group &&
               num_cpus_per_actor == other.num_cpus_per_actor && num_gpus_in_node == other.num_gpus_in_node;
    }

    // Number of whole nodes needed (num_gpu_actors_in_group / num_gpus_in_node). Throws std::logic_error
    // when num_gpus_in_node is 0 (the Rust integer division panics).
    std::size_t num_nodes_needed() const;
    // num_cpus_per_actor * num_gpus_in_node.
    FixedUtil num_cpus_needed_per_node() const;
};

struct SpmdSmallerThanNodeResources {
    std::uint16_t num_gpu_actors_in_group = 0;
    FixedUtil num_cpus_per_actor;
    std::uint8_t num_gpus_in_node = 0;

    SpmdSmallerThanNodeResources() = default;
    SpmdSmallerThanNodeResources(std::uint16_t actors, FixedUtil cpus_per_actor, std::uint8_t gpus_in_node)
        : num_gpu_actors_in_group(actors), num_cpus_per_actor(cpus_per_actor), num_gpus_in_node(gpus_in_node) {}
    bool operator==(const SpmdSmallerThanNodeResources& other) const {
        return num_gpu_actors_in_group == other.num_gpu_actors_in_group &&
               num_cpus_per_actor == other.num_cpus_per_actor && num_gpus_in_node == other.num_gpus_in_node;
    }
};

// The data-carrying variants of the Rust enum WorkerShape. Construct with the make_* functions; read
// the payload with the accessors, which throw std::logic_error when the kind does not match.
class WorkerShape {
public:
    enum class Kind { CpuOnly, FractionalGpu, WholeNumberedGpu, SpmdNodeMultiple, SpmdSmallerThanNode };

    static WorkerShape make_cpu_only(const CpuOnly& config);
    static WorkerShape make_fractional_gpu(const FractionalGpu& config);
    static WorkerShape make_whole_numbered_gpu(const WholeNumberedGpu& config);
    static WorkerShape make_spmd_node_multiple(const SpmdNodeMultiple& config);
    static WorkerShape make_spmd_smaller_than_node(const SpmdSmallerThanNodeResources& config);

    Kind kind() const { return kind_; }
    const CpuOnly& cpu_only() const;
    const FractionalGpu& fractional_gpu() const;
    const WholeNumberedGpu& whole_numbered_gpu() const;
    const SpmdNodeMultiple& spmd_node_multiple() const;
    const SpmdSmallerThanNodeResources& spmd_smaller_than_node() const;

    PoolOfResources to_pool() const;
    bool is_spmd() const;

private:
    explicit WorkerShape(Kind kind) : kind_(kind) {}

    Kind kind_;
    CpuOnly cpu_only_;
    FractionalGpu fractional_gpu_;
    WholeNumberedGpu whole_numbered_gpu_;
    SpmdNodeMultiple spmd_node_multiple_;
    SpmdSmallerThanNodeResources spmd_smaller_than_node_;
};

// A user friendly way to specify the resources required for something.
struct Resources {
    float cpus = 0.0f;
    float gpus = 0.0f;
    bool is_spmd = false;

    Resources() = default;
    Resources(float num_cpus, float num_gpus, bool spmd) : cpus(num_cpus), gpus(num_gpus), is_spmd(spmd) {}
    bool operator==(const Resources& other) const {
        return cpus == other.cpus && gpus == other.gpus && is_spmd == other.is_spmd;
    }

    // Translates the user request into a WorkerShape. Throws ShapeError when the request is invalid.
    WorkerShape to_shape(const ClusterResources& cluster_resources) const;
    PoolOfResources to_pool(const ClusterResources& cluster_resources) const;
};

// Thrown in place of the Rust ShapeError result. Message text follows the thiserror attributes.
class ShapeError : public std::exception {
public:
    // The Rust variants. EntireGpuNotInteger and EntireGpuWithCodecs exist in Rust but are never produced
    // by to_shape(), so they are never produced here either.
    enum class Kind {
        NegativeValues,
        ZeroResources,
        EntireGpuNotInteger,
        EntireGpuWithCodecs,
        GpuNotInteger,
        FractionalGpuNotValid,
        SpmdGpuNotInteger,
    };

    ShapeError(Kind kind, const Resources& resources);

    Kind kind() const { return kind_; }
    const Resources& resources() const { return resources_; }
    const char* what() const noexcept override { return message_.c_str(); }

private:
    Kind kind_;
    Resources resources_;
    std::string message_;
};

// Rust uuid::Uuid (uuid crate, v4), stored as 16 bytes. new_v4() uses std::mt19937 seeded from
// std::random_device; it yields unique-enough ids for node/GPU labels, not a cryptographic UUID.
struct Uuid {
    std::array<std::uint8_t, 16> bytes;

    Uuid() : bytes() {}
    // Random RFC 4122 version 4 UUID.
    static Uuid new_v4();
    // Canonical lowercase form, 8-4-4-4-12 hex digits (the Display form of uuid::Uuid).
    std::string to_string() const;

    bool operator==(const Uuid& other) const { return bytes == other.bytes; }
    bool operator!=(const Uuid& other) const { return !(*this == other); }
};

// Represents the state of allocation for a single GPU.
struct GpuResources {
    std::uint8_t index = 0;
    Uuid uuid_;
    FixedUtil used_fraction;

    GpuResources() = default;
    GpuResources(std::uint8_t gpu_index, Uuid gpu_uuid, FixedUtil fraction)
        : index(gpu_index), uuid_(gpu_uuid), used_fraction(fraction) {}
    bool operator==(const GpuResources& other) const {
        return index == other.index && uuid_ == other.uuid_ && used_fraction == other.used_fraction;
    }

    bool is_fully_unallocated() const { return used_fraction == FixedUtil::zero(); }
    PoolOfResources used_pool() const;
    PoolOfResources free_pool() const;
};

// The allocation a worker takes on one GPU of a node. `offset` indexes NodeResources::gpus (it is not the
// hardware index; that is GpuResources::index).
struct GpuAllocation {
    std::size_t offset = 0;
    FixedUtil used_fraction;

    GpuAllocation() = default;
    GpuAllocation(std::size_t gpu_offset, FixedUtil fraction) : offset(gpu_offset), used_fraction(fraction) {}
    bool operator==(const GpuAllocation& other) const {
        return offset == other.offset && used_fraction == other.used_fraction;
    }
};

// All the resources allocated to a single worker.
struct WorkerResources {
    std::string node;
    FixedUtil cpus;
    std::vector<GpuAllocation> gpus;

    WorkerResources() = default;
    WorkerResources(std::string node_id, FixedUtil num_cpus, std::vector<GpuAllocation> gpu_allocations = {})
        : node(std::move(node_id)), cpus(num_cpus), gpus(std::move(gpu_allocations)) {}
    bool operator==(const WorkerResources& other) const {
        return node == other.node && cpus == other.cpus && gpus == other.gpus;
    }

    PoolOfResources to_pool() const;
};

struct WorkerGroupResources {
    std::vector<WorkerResources> workers;

    bool operator==(const WorkerGroupResources& other) const { return workers == other.workers; }
};

// Thrown in place of the Rust AllocationError result. Rust panics (e.g. a GPU offset out of range inside
// allocate) are std::logic_error, not AllocationError.
class AllocationError : public std::exception {
public:
    enum class Kind { GpuIndexOutOfRange, NotEnoughResources, NodeNotFound };

    static AllocationError gpu_index_out_of_range(std::size_t gpu_index);
    static AllocationError not_enough_resources(std::string node, PoolOfResources resources,
                                                PoolOfResources available);
    static AllocationError node_not_found(std::string node);

    Kind kind() const { return kind_; }
    // Valid for GpuIndexOutOfRange.
    std::size_t gpu_index() const { return gpu_index_; }
    // Valid for NotEnoughResources and NodeNotFound.
    const std::string& node() const { return node_; }
    // Valid for NotEnoughResources.
    const PoolOfResources& resources() const { return resources_; }
    const PoolOfResources& available() const { return available_; }
    const char* what() const noexcept override { return message_.c_str(); }

private:
    AllocationError(Kind kind, std::size_t gpu_index, std::string node, PoolOfResources resources,
                    PoolOfResources available, std::string message);

    Kind kind_;
    std::size_t gpu_index_;
    std::string node_;
    PoolOfResources resources_;
    PoolOfResources available_;
    std::string message_;
};

// All the resources available on a single node.
struct NodeResources {
    FixedUtil used_cpus;
    FixedUtil total_cpus;
    std::vector<GpuResources> gpus;
    bool has_name = false;  // Rust Option<String>: false is None
    std::string name;

    NodeResources() = default;
    NodeResources(FixedUtil used, FixedUtil total, std::vector<GpuResources> gpu_list);
    NodeResources(FixedUtil used, FixedUtil total, std::vector<GpuResources> gpu_list, std::string node_name);

    bool operator==(const NodeResources& other) const {
        return used_cpus == other.used_cpus && total_cpus == other.total_cpus && gpus == other.gpus &&
               has_name == other.has_name && name == other.name;
    }

    // A "uniform" node: num_cpus CPUs and num_gpus GPUs with fresh random UUIDs, nothing allocated.
    static NodeResources make_uniform(std::uint32_t num_cpus, std::uint32_t num_gpus);

    PoolOfResources used_pool() const;
    PoolOfResources free_pool() const;
    std::size_t num_gpus() const { return gpus.size(); }
    std::size_t num_fully_unallocated_gpus() const;
    bool all_gpus_fully_unallocated() const;
    PoolOfResources total_pool() const;

    bool can_allocate(const WorkerResources& resources) const;
    // Throws AllocationError(NotEnoughResources) and leaves the node unchanged when the CPUs or a GPU
    // fraction do not fit. An out-of-range GPU offset is a panic (std::logic_error), as in Rust.
    void allocate(const WorkerResources& resources);
    void release_allocation(const WorkerResources& resources);
};

// The total resources available in the cluster, by node id.
struct ClusterResources {
    std::map<std::string, NodeResources> nodes;

    ClusterResources() = default;
    explicit ClusterResources(std::map<std::string, NodeResources> node_map) : nodes(std::move(node_map)) {}

    static ClusterResources make_uniform(const NodeResources& node_resources, const std::vector<std::string>& node_ids);

    // Allocates all workers, or none: on failure the successful ones are released and the error is rethrown.
    void allocate_multiple(const std::vector<WorkerResources>& workers);
    // Releases all resources, or none (Rust rolls back the released ones on error; release_allocation cannot
    // fail here, so the rollback is never reached).
    void release_allocations(const std::vector<WorkerResources>& resources);

    // Throws AllocationError when the node cannot take the worker.
    void allocate(const WorkerResources& worker);
    void release_allocation(const WorkerResources& resources);

    std::size_t calc_most_common_num_gpus_per_node() const;
    std::size_t num_nodes() const { return nodes.size(); }
    // Sums the GPU count of every node. The Rust function has this name and returns the total, not the used count.
    std::size_t num_used_gpus() const;
    float num_used_cpus() const;
    float num_total_cpus() const;
    std::size_t num_total_gpus() const;

    PoolOfResources used_pool() const;
    PoolOfResources free_pool() const;
    PoolOfResources total_pool() const;

    // Plain ASCII table of cluster, node and GPU utilisation (see the header comment for differences).
    std::string make_detailed_utilization_table() const;
};

// An allocated worker.
struct Worker {
    std::string id;
    std::string stage_name;
    WorkerResources allocation;

    Worker() = default;
    Worker(std::string worker_id, std::string stage, WorkerResources alloc)
        : id(std::move(worker_id)), stage_name(std::move(stage)), allocation(std::move(alloc)) {}
    bool operator==(const Worker& other) const {
        return id == other.id && stage_name == other.stage_name && allocation == other.allocation;
    }
};

struct WorkerGroup {
    std::string id;
    std::string stage_name;
    std::vector<WorkerResources> allocations;

    static WorkerGroup from_worker(const Worker& worker);

    // One WorkerResources per GPU of each allocation, with the allocation's CPUs divided evenly among its GPUs.
    std::vector<WorkerResources> split_allocation_per_gpu() const;
};

struct NodeInfo {
    std::string node_id;

    NodeInfo() = default;
    explicit NodeInfo(std::string id) : node_id(std::move(id)) {}
    bool operator==(const NodeInfo& other) const { return node_id == other.node_id; }
};

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
