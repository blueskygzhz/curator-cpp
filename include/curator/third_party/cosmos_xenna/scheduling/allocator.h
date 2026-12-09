#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_ALLOCATOR_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_ALLOCATOR_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/allocator.rs, everything before its
// #[cfg(test)] module. The tests are in tests/cosmos_xenna_allocator_test.cc.
//
// Ported (same names as the Rust items, unless noted):
//   NodeWorkers, StageWorkers, WorkerAllocatorError (+ DuplicateWorkerId, WorkerNotFound, Allocation),
//   WorkerAllocator with new (two constructors, see below), num_nodes, add_worker, add_workers, get_worker,
//   remove_worker, delete_workers, get_mut_cluster_resources, get_cluster_resources, get_workers,
//   get_num_workers_per_stage, calculate_lowest_allocated_node_by_cpu, calculate_node_cpu_utilizations,
//   make_detailed_utilization_table, get_gpu_index, get_workers_in_stage, and the private helpers
//   ensure_worker_id_absent and create_bar_chart (create_bar_chart lives in allocator.cc).
//
// Not ported:
//   * pyo3: #[pyclass], #[pymethods], #[pyo3(name = ...)], py_new, py_add_worker, py_remove_worker,
//     py_make_detailed_utilization_table (thin Python wrappers around the methods above),
//     impl From<WorkerAllocatorError> for PyErr, register_module, ImportablePyModuleBuilder. The
//     commented-out py_totals and py_available_resources in the Rust source are not ported either.
//   * serde: allocator.rs has no serde items, so nothing is skipped for serde here.
//   * comfy_table: make_detailed_utilization_table() returns a plain ASCII table with the same rows and the
//     same bar chart, without the UTF8_FULL preset or dynamic terminal-width wrapping (same choice as
//     ClusterResources::make_detailed_utilization_table in resources.h).
//
// Error model:
//   * Rust Result<T, WorkerAllocatorError>: the function returns T and throws WorkerAllocatorError
//     (std::exception). Its Allocation variant holds an AllocationError (the Rust #[from] conversion).
//     Display texts follow the thiserror attributes.
//   * Rust Option<Vec<WorkerGroup>> in WorkerAllocator::new: the constructor without workers is the None
//     case; the constructor with a vector is the Some case. Some(empty) and None behave the same.
//   * Rust Option<String> (calculate_lowest_allocated_node_by_cpu): OptionalNodeId, has_value false is None.
//   * Rust panics (expect/unwrap on a missing node, stage or worker, and a GPU offset out of range in
//     get_gpu_index): std::logic_error.
//   * Rust HashMap<String, _> and HashSet<String>: std::map and std::set, so iteration is ordered by key.
//     The Rust order is unspecified, so the C++ order is one valid Rust outcome. Where the Rust result
//     depends on the order, C++ does the following:
//       - get_workers() visits stages in name order and workers in id order within a stage.
//       - calculate_lowest_allocated_node_by_cpu() returns the first node in id order among equal minima
//         (Rust min_by also returns the first of equal minima, but over a HashMap iteration order).
//       - make_detailed_utilization_table() numbers nodes "Node 0", "Node 1", ... in id order, and GPUs
//         "GPU 0", ... in offset order, as the Rust code does for each node's Vec.
//   * Rust Vec<WorkerGroup> arguments are taken by value, as Rust takes ownership.

#include <cstddef>
#include <exception>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

// Rust Option<String>: has_value false is None.
struct OptionalNodeId {
    bool has_value = false;
    std::string node_id;
};

// Workers of one node (Rust NodeWorkers). Not used by WorkerAllocator itself, kept for the port.
struct NodeWorkers {
    std::map<std::string, WorkerGroup> by_id;
};

// Workers of one pipeline stage (Rust StageWorkers).
struct StageWorkers {
    std::map<std::string, WorkerGroup> by_id;
};

// Thrown in place of the Rust WorkerAllocatorError result.
class WorkerAllocatorError : public std::exception {
public:
    enum class Kind { DuplicateWorkerId, WorkerNotFound, Allocation };

    static WorkerAllocatorError duplicate_worker_id(std::string worker_id);
    static WorkerAllocatorError worker_not_found(std::string worker_id);
    // Rust #[from] AllocationError.
    static WorkerAllocatorError allocation(const AllocationError& error);

    Kind kind() const { return kind_; }
    // Valid for DuplicateWorkerId and WorkerNotFound.
    const std::string& worker_id() const { return worker_id_; }
    // Valid for Allocation; null for the other kinds.
    const AllocationError* allocation_error() const { return allocation_error_.get(); }
    const char* what() const noexcept override { return message_.c_str(); }

private:
    WorkerAllocatorError(Kind kind, std::string worker_id, std::shared_ptr<const AllocationError> allocation_error,
                         std::string message);

    Kind kind_;
    std::string worker_id_;
    std::shared_ptr<const AllocationError> allocation_error_;
    std::string message_;
};

// Manages resource allocation for distributed pipeline workers across nodes.
//
// Tracks the physical allocation in cluster_resources and the logical grouping of workers by stage in
// stages_state. A stage entry stays in stages_state after its last worker is removed, as in Rust, so
// get_num_workers_per_stage() can report 0 for it.
class WorkerAllocator {
public:
    ClusterResources cluster_resources;
    std::map<std::string, StageWorkers> stages_state;

    // Rust WorkerAllocator::new(cluster_resources, None). Does not fail.
    explicit WorkerAllocator(ClusterResources cluster);
    // Rust WorkerAllocator::new(cluster_resources, Some(workers)). Throws WorkerAllocatorError like add_workers.
    WorkerAllocator(ClusterResources cluster, std::vector<WorkerGroup> workers);

    std::size_t num_nodes() const;

    // Throws WorkerAllocatorError::DuplicateWorkerId or ::Allocation; on error nothing is changed.
    void add_worker(WorkerGroup worker);
    // Throws DuplicateWorkerId (within the batch or against existing workers) or Allocation. On a failure
    // in the middle of the batch, the workers already added are removed again.
    void add_workers(std::vector<WorkerGroup> workers);
    // Throws WorkerNotFound.
    const WorkerGroup& get_worker(const std::string& worker_id) const;
    // Removes the worker and releases its allocations. Throws WorkerNotFound.
    WorkerGroup remove_worker(const std::string& worker_id);
    // Deletes in order. On failure, the workers already deleted are added back and the error is rethrown.
    void delete_workers(const std::vector<std::string>& worker_ids);

    ClusterResources& get_mut_cluster_resources();
    const ClusterResources& get_cluster_resources() const;

    std::vector<WorkerGroup> get_workers() const;
    std::map<std::string, std::size_t> get_num_workers_per_stage() const;

    // The node with the lowest CPU utilization (first in node id order among equal values); has_value is
    // false when the cluster has no nodes.
    OptionalNodeId calculate_lowest_allocated_node_by_cpu() const;
    // used_cpus / total_cpus per node, 0 for a node with no CPUs.
    std::map<std::string, float> calculate_node_cpu_utilizations() const;

    // Plain ASCII table of the CPU and GPU utilization of each node (see the header comment for differences).
    std::string make_detailed_utilization_table() const;

    // Index (GpuResources::index) of the GPU at `gpu_offset` in node `node_id`. Throws std::logic_error
    // when the node or the GPU offset does not exist (the Rust code panics).
    std::size_t get_gpu_index(const std::string& node_id, std::size_t gpu_offset) const;

    std::vector<WorkerGroup> get_workers_in_stage(const std::string& stage_name) const;

private:
    void ensure_worker_id_absent(const std::string& worker_id) const;
    const WorkerGroup* find_worker(const std::string& worker_id) const;
};

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
