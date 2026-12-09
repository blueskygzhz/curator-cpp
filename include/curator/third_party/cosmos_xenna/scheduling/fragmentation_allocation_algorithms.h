#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_FRAGMENTATION_ALLOCATION_ALGORITHMS_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_FRAGMENTATION_ALLOCATION_ALGORITHMS_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/fragmentation_allocation_algorithms.rs, everything
// before its #[cfg(test)] module (lines 1-709 of the file). The checks are in
// tests/cosmos_xenna_fragmentation_test.cc, one per Rust #[test] (37 of them).
//
// Ported (same names as the Rust items, unless noted):
//   Stage, Workload, FragmentationResult, gpu_can_be_used_to_allocate, node_can_allocate,
//   find_possible_allocations_on_node, calculate_unallocatable_gpus_fragment_for_shape_on_node,
//   estimate_fragmentation_on_node, estimate_fragmentation_on_cluster,
//   find_best_allocation_using_fragmentation_gradient_descent,
//   find_worker_to_delete_using_fragmentation_gradient_descent, SpmdNodeMultipleAllocation,
//   find_best_allocation_for_spmd_node_multiple, find_worker_group_to_delete_for_spmd_node_multiple.
//   * Rust AllocationResult is FragmentationAllocationResult here: scheduling/naiive_worker_allocation.h already
//     declares an AllocationResult in this namespace.
//   * calculate_unallocatable_gpus_fragment_for_shape_on_node is private in Rust. It is declared here because the
//     Rust tests call it directly.
//   * The Rust private helpers number_of_gpus_which_can_be_used_for_shape, num_fully_unallocated_gpus and
//     allocate_whole_gpus are in the .cc file (anonymous namespace).
//
// Not ported:
//   * pyo3 and serde: this file uses neither, so nothing is skipped for them.
//   * log::trace! in find_worker_to_delete_using_fragmentation_gradient_descent: this port does not log.
//   * The Rust test helper init() (env_logger): no logger here.
//
// Error model and type mapping:
//   * Rust Option<T>: a has_* flag plus the value (false is None), as in resources.h. Used for
//     FragmentationAllocationResult::resources, reused_worker and FragmentationResult::maybe_reused_worker.
//   * Rust &HashMap<String, T> arguments: const std::map<std::string, T>*, or a reference when the Rust argument is
//     not an Option. The Rust Option<&HashMap> is a nullable pointer.
//   * Rust f32: float. usize: std::size_t. u8 num_gpus: std::uint8_t.
//   * Rust panics (assert!, expect, unwrap, the SpmdNodeMultiple panics): std::logic_error. Rust Result errors
//     from NodeResources::allocate (expect("allocate")) are turned into the same logic_error.
//
// Iteration order (Rust HashMap iteration order is unspecified, so the Rust result for an exact tie is not fixed by
// the code). This port uses std::map, so the order is ascending key order. Where it matters:
//   * find_best_allocation_using_fragmentation_gradient_descent: the candidates are the reusable workers in key
//     order, then the fresh allocations node by node in node id order, and each node's allocations in GPU offset
//     order. Rust's min_by returns the first of several equal minima, so an exact tie goes to the earlier candidate
//     here. In Rust a tie between two nodes or two reusable workers is decided by HashMap order. That choice is not
//     defined by the Rust code, and this port does not reproduce it: it picks the smallest node id / worker id.
//   * find_worker_to_delete_using_fragmentation_gradient_descent: ties on (frag_delta, -used) go to the smallest
//     worker id. Rust picks the first in HashMap order, which the Rust code does not define.
//   * estimate_fragmentation_on_cluster: nodes are summed in node id order. Rust sums in HashMap order. f32 addition
//     is not associative, so the last bits of the result can differ from Rust.
//   * find_best_allocation_for_spmd_node_multiple: the nodes are taken in node id order and then stably sorted by
//     name, as Rust does with sort_by. Nodes with equal names (only possible when both are None) keep id order.
//   * find_worker_group_to_delete_for_spmd_node_multiple: Rust returns an arbitrary key (HashMap keys().next()). This
//     port returns the smallest key.

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

// --------------------
// Stages and workloads
// --------------------

// A stage in the workload with associated frequency and resource shape requirements.
struct Stage {
    float frequency = 0.0f;
    WorkerShape shape;

    Stage(float stage_frequency, WorkerShape stage_shape) : frequency(stage_frequency), shape(stage_shape) {}
};

// The expected distribution of tasks in the cluster. Frequencies should sum to 1.
struct Workload {
    std::vector<Stage> stages;
};

// --------------------
// Results
// --------------------

// Fragmentation before and after a potential allocation.
struct FragmentationResult {
    float fragmentation_before = 0.0f;
    float fragmentation_after = 0.0f;
    float node_remaining_resources = 0.0f;
    WorkerResources worker_allocation;
    bool has_maybe_reused_worker = false;
    Worker maybe_reused_worker;

    // after - before.
    float fragmentation_change() const { return fragmentation_after - fragmentation_before; }
    // True when this result reuses an existing worker.
    bool is_reused_worker() const { return has_maybe_reused_worker; }
};

// Result of an allocation attempt (Rust AllocationResult; see the header comment for the name).
struct FragmentationAllocationResult {
    bool did_allocate = false;
    bool has_resources = false;
    WorkerResources resources;
    bool has_reused_worker = false;
    Worker reused_worker;
};

// --------------------
// Feasibility checks
// --------------------

// True when the GPU can contribute to allocating the shape (a fractional shape fits in its free part, a whole or
// SPMD shape needs the GPU to be fully unallocated, CPU-only shapes never use a GPU).
bool gpu_can_be_used_to_allocate(const GpuResources& gpu, const WorkerShape& shape);

// True when the node has enough CPUs and GPUs for the shape.
bool node_can_allocate(const NodeResources& node_resources, const WorkerShape& shape);

// Every way to allocate the shape on this node (empty if none). Panics for SpmdNodeMultiple.
std::vector<WorkerResources> find_possible_allocations_on_node(const NodeResources& node_resources,
                                                               const WorkerShape& shape,
                                                               const std::string& node_id);

// Amount of GPU capacity on the node that cannot be used by the shape (the task-level F_n(m) of the paper).
float calculate_unallocatable_gpus_fragment_for_shape_on_node(const NodeResources& node_resources,
                                                              const WorkerShape& shape);

// Workload-weighted fragmentation of one node.
float estimate_fragmentation_on_node(const NodeResources& node_resources, const Workload& workload);

// Sum of estimate_fragmentation_on_node over all nodes.
float estimate_fragmentation_on_cluster(const ClusterResources& cluster_resources, const Workload& workload);

// --------------------
// Allocation algorithms
// --------------------

// Finds the allocation that gives the smallest fragmentation change. reusable_workers may be null (Rust None).
// reuse_fragmentation_equivalent is subtracted from the change of a reused worker. The cluster is left unchanged.
// Throws std::logic_error for SpmdNodeMultiple (the Rust code panics).
FragmentationAllocationResult find_best_allocation_using_fragmentation_gradient_descent(
    ClusterResources& cluster, const Workload& workload, const WorkerShape& shape,
    const std::map<std::string, Worker>* reusable_workers, float worker_reuse_fragmentation_equivalent);

// The worker whose removal gives the smallest fragmentation change (ties: more used node first). Throws
// std::logic_error when potential_workers is empty. The cluster is left unchanged.
std::string find_worker_to_delete_using_fragmentation_gradient_descent(
    ClusterResources& cluster, const Workload& workload, const std::map<std::string, Worker>& potential_workers);

struct SpmdNodeMultipleAllocation {
    std::vector<WorkerResources> worker_allocations;
};

// Takes the first num_gpu_actors_in_group / num_gpus_in_node fully free nodes, sorted by name. Empty when there are
// not enough nodes. Throws std::logic_error when num_gpus_in_node is 0.
SpmdNodeMultipleAllocation find_best_allocation_for_spmd_node_multiple(const ClusterResources& cluster,
                                                                       const SpmdNodeMultiple& shape);

// Returns the smallest worker group id (see the header comment). Throws std::logic_error when the map is empty.
std::string find_worker_group_to_delete_for_spmd_node_multiple(
    ClusterResources& cluster, const SpmdNodeMultiple& shape,
    const std::map<std::string, WorkerGroup>& potential_worker_groups);

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
