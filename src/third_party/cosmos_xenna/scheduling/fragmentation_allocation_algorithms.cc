// Port of cosmos-xenna v0.2.0 scheduling/fragmentation_allocation_algorithms.rs (the part before its #[cfg(test)]
// module). Scope, iteration order and error model are documented in fragmentation_allocation_algorithms.h.

#include "curator/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// Rust panics (assert!, expect, unwrap, unsupported shapes) are reported as std::logic_error.
[[noreturn]] void panic(const char* message) { throw std::logic_error(message); }

// Rust node_map.get_mut(id).expect("node").
NodeResources& node_lookup(std::map<std::string, NodeResources>& nodes, const std::string& node_id) {
    auto it = nodes.find(node_id);
    if (it == nodes.end()) {
        panic("node");
    }
    return it->second;
}

// Rust node.allocate(..).expect("allocate").
void allocate_expect(NodeResources& node, const WorkerResources& allocation) {
    try {
        node.allocate(allocation);
    } catch (const AllocationError&) {
        panic("allocate");
    }
}

// Rust (f32, f32)::partial_cmp(..).unwrap_or(Ordering::Equal): a NaN in the compared component makes the pair
// compare Equal (the first component decides when it is not NaN; a NaN first component gives Equal at once).
int cmp_pair(float a0, float a1, float b0, float b1) {
    if (std::isnan(a0) || std::isnan(b0)) {
        return 0;
    }
    if (a0 < b0) {
        return -1;
    }
    if (a0 > b0) {
        return 1;
    }
    if (std::isnan(a1) || std::isnan(b1)) {
        return 0;
    }
    if (a1 < b1) {
        return -1;
    }
    if (a1 > b1) {
        return 1;
    }
    return 0;
}

// Cost of a result for the min_by in find_best_allocation_using_fragmentation_gradient_descent:
// (fragmentation change, -remaining resources), with the reuse bonus subtracted from the change of a reused worker.
int compare_costs(const FragmentationResult& a, const FragmentationResult& b, float reuse_equivalent) {
    float a_change = a.fragmentation_change();
    if (a.is_reused_worker()) {
        a_change -= reuse_equivalent;
    }
    float b_change = b.fragmentation_change();
    if (b.is_reused_worker()) {
        b_change -= reuse_equivalent;
    }
    return cmp_pair(a_change, -a.node_remaining_resources, b_change, -b.node_remaining_resources);
}

// Rust num_fully_unallocated_gpus (private helper).
std::size_t num_fully_unallocated_gpus(const NodeResources& node_resources) {
    std::size_t count = 0;
    for (const auto& gpu : node_resources.gpus) {
        if (gpu.is_fully_unallocated()) {
            ++count;
        }
    }
    return count;
}

// Rust number_of_gpus_which_can_be_used_for_shape (private helper).
std::size_t number_of_gpus_which_can_be_used_for_shape(const NodeResources& node_resources,
                                                       const WorkerShape& shape) {
    std::size_t count = 0;
    for (const auto& gpu : node_resources.gpus) {
        if (gpu_can_be_used_to_allocate(gpu, shape)) {
            ++count;
        }
    }
    return count;
}

// Rust allocate_whole_gpus (private helper). Takes the first num_gpus GPUs that can take the shape, each at
// fraction 1.0. Returns no allocation when there are too few such GPUs.
std::vector<WorkerResources> allocate_whole_gpus(const NodeResources& node_resources, const WorkerShape& shape,
                                                 const std::string& node_id, std::uint8_t num_gpus,
                                                 FixedUtil num_cpus_per_gpu) {
    std::vector<std::size_t> available_gpus;
    for (std::size_t offset = 0; offset < node_resources.gpus.size(); ++offset) {
        if (gpu_can_be_used_to_allocate(node_resources.gpus[offset], shape)) {
            available_gpus.push_back(offset);
        }
    }

    if (static_cast<std::size_t>(num_gpus) > available_gpus.size()) {
        return std::vector<WorkerResources>();
    }

    std::vector<GpuAllocation> gpus;
    for (std::size_t i = 0; i < static_cast<std::size_t>(num_gpus); ++i) {
        gpus.push_back(GpuAllocation(available_gpus[i], FixedUtil::one()));
    }

    std::vector<WorkerResources> out;
    out.push_back(WorkerResources(node_id, num_cpus_per_gpu * FixedUtil::from_num(num_gpus), gpus));
    return out;
}

}  // namespace

// --------------------
// Feasibility checks
// --------------------

bool gpu_can_be_used_to_allocate(const GpuResources& gpu, const WorkerShape& shape) {
    switch (shape.kind()) {
        case WorkerShape::Kind::CpuOnly:
            return false;
        case WorkerShape::Kind::FractionalGpu:
            return gpu.used_fraction + shape.fractional_gpu().gpu_fraction <= FixedUtil::one();
        case WorkerShape::Kind::WholeNumberedGpu:
        case WorkerShape::Kind::SpmdNodeMultiple:
        case WorkerShape::Kind::SpmdSmallerThanNode:
            return gpu.is_fully_unallocated();
    }
    return false;
}

bool node_can_allocate(const NodeResources& node_resources, const WorkerShape& shape) {
    // CPU check
    FixedUtil needed_cpus;
    switch (shape.kind()) {
        case WorkerShape::Kind::CpuOnly:
            needed_cpus = shape.cpu_only().num_cpus;
            break;
        case WorkerShape::Kind::FractionalGpu:
            needed_cpus = shape.fractional_gpu().num_cpus;
            break;
        case WorkerShape::Kind::WholeNumberedGpu: {
            const WholeNumberedGpu& s = shape.whole_numbered_gpu();
            needed_cpus = s.num_cpus * FixedUtil::from_num(s.num_gpus);
            break;
        }
        case WorkerShape::Kind::SpmdSmallerThanNode: {
            const SpmdSmallerThanNodeResources& s = shape.spmd_smaller_than_node();
            needed_cpus = s.num_cpus_per_actor * FixedUtil::from_num(s.num_gpu_actors_in_group);
            break;
        }
        case WorkerShape::Kind::SpmdNodeMultiple:
            needed_cpus = shape.spmd_node_multiple().num_cpus_needed_per_node();
            break;
    }

    if (node_resources.used_cpus + needed_cpus > node_resources.total_cpus) {
        return false;
    }

    switch (shape.kind()) {
        case WorkerShape::Kind::CpuOnly:
            return true;
        case WorkerShape::Kind::FractionalGpu:
            return number_of_gpus_which_can_be_used_for_shape(node_resources, shape) > 0;
        case WorkerShape::Kind::WholeNumberedGpu:
            return num_fully_unallocated_gpus(node_resources) >=
                   static_cast<std::size_t>(shape.whole_numbered_gpu().num_gpus);
        case WorkerShape::Kind::SpmdSmallerThanNode:
            return num_fully_unallocated_gpus(node_resources) >=
                   static_cast<std::size_t>(shape.spmd_smaller_than_node().num_gpu_actors_in_group);
        case WorkerShape::Kind::SpmdNodeMultiple: {
            const SpmdNodeMultiple& s = shape.spmd_node_multiple();
            return node_resources.num_gpus() == static_cast<std::size_t>(s.num_gpus_in_node) &&
                   node_resources.all_gpus_fully_unallocated();
        }
    }
    return false;
}

std::vector<WorkerResources> find_possible_allocations_on_node(const NodeResources& node_resources,
                                                               const WorkerShape& shape,
                                                               const std::string& node_id) {
    if (!node_can_allocate(node_resources, shape)) {
        return std::vector<WorkerResources>();
    }

    switch (shape.kind()) {
        // CPU-only tasks: simple allocation of just CPU cores.
        case WorkerShape::Kind::CpuOnly: {
            std::vector<WorkerResources> out;
            out.push_back(WorkerResources(node_id, shape.cpu_only().num_cpus, std::vector<GpuAllocation>()));
            return out;
        }
        // Fractional GPU tasks: one allocation per GPU that has enough free capacity.
        case WorkerShape::Kind::FractionalGpu: {
            const FractionalGpu& s = shape.fractional_gpu();
            std::vector<WorkerResources> out;
            for (std::size_t gpu_offset = 0; gpu_offset < node_resources.gpus.size(); ++gpu_offset) {
                if (!gpu_can_be_used_to_allocate(node_resources.gpus[gpu_offset], shape)) {
                    continue;
                }
                std::vector<GpuAllocation> gpus;
                gpus.push_back(GpuAllocation(gpu_offset, s.gpu_fraction));
                out.push_back(WorkerResources(node_id, s.num_cpus, gpus));
            }
            return out;
        }
        // Whole GPUs: the Rust code takes the first free GPUs only. GPUs on one node are interchangeable for the
        // fragmentation measure, so the other combinations are not needed.
        case WorkerShape::Kind::WholeNumberedGpu: {
            const WholeNumberedGpu& s = shape.whole_numbered_gpu();
            return allocate_whole_gpus(node_resources, shape, node_id, s.num_gpus, s.num_cpus);
        }
        // SPMD smaller than node: same as WholeNumberedGpu. The Rust code casts the actor count to u8 (truncating).
        case WorkerShape::Kind::SpmdSmallerThanNode: {
            const SpmdSmallerThanNodeResources& s = shape.spmd_smaller_than_node();
            return allocate_whole_gpus(node_resources, shape, node_id,
                                       static_cast<std::uint8_t>(s.num_gpu_actors_in_group), s.num_cpus_per_actor);
        }
        case WorkerShape::Kind::SpmdNodeMultiple:
            panic("SpmdNodeMultiple is not supported in find_possible_allocations_on_node");
    }
    return std::vector<WorkerResources>();
}

// Rust calculate_unallocatable_gpus_fragment_for_shape_on_node: the GPU capacity the shape cannot use.
float calculate_unallocatable_gpus_fragment_for_shape_on_node(const NodeResources& node_resources,
                                                              const WorkerShape& shape) {
    // Rust f32 Sum starts from -0.0 (the neutral element), which only shows in the sign of an empty sum.
    float total_available_gpus = -0.0f;
    for (const auto& gpu : node_resources.gpus) {
        total_available_gpus += 1.0f - gpu.used_fraction.to_f32();
    }

    // Case 1: CPU-only shapes use no GPU compute, so all available GPU capacity is fragmented.
    if (shape.kind() == WorkerShape::Kind::CpuOnly) {
        return total_available_gpus;
    }

    // Case 2: the shape cannot be allocated on this node at all.
    if (!node_can_allocate(node_resources, shape)) {
        return total_available_gpus;
    }

    // Case 3: count the capacity of the GPUs that cannot contribute to the allocation.
    float out = 0.0f;
    for (const auto& gpu : node_resources.gpus) {
        if (!gpu_can_be_used_to_allocate(gpu, shape)) {
            out += 1.0f - gpu.used_fraction.to_f32();
        }
    }
    return out;
}

float estimate_fragmentation_on_node(const NodeResources& node_resources, const Workload& workload) {
    float out = 0.0f;
    for (const Stage& stage : workload.stages) {
        const float unallocatable_gpus = calculate_unallocatable_gpus_fragment_for_shape_on_node(node_resources, stage.shape);
        out += stage.frequency * unallocatable_gpus;
    }
    return out;
}

float estimate_fragmentation_on_cluster(const ClusterResources& cluster_resources, const Workload& workload) {
    // Rust f32 Sum (neutral element -0.0), over the nodes in node id order (see the header on ordering).
    float out = -0.0f;
    for (const auto& entry : cluster_resources.nodes) {
        out += estimate_fragmentation_on_node(entry.second, workload);
    }
    return out;
}

// --------------------
// Allocation algorithms
// --------------------

FragmentationAllocationResult find_best_allocation_using_fragmentation_gradient_descent(
    ClusterResources& cluster, const Workload& workload, const WorkerShape& shape,
    const std::map<std::string, Worker>* reusable_workers, float worker_reuse_fragmentation_equivalent) {
    // Shape::SpmdNodeMultiple is not implemented. This code path should not be reached.
    if (shape.kind() == WorkerShape::Kind::SpmdNodeMultiple) {
        panic("SpmdNodeMultiple is not implemented. This code path should not be reached.");
    }

    std::vector<FragmentationResult> results;

    // First, the reusable workers, to avoid thrashing between creating and destroying workers.
    if (reusable_workers != nullptr) {
        for (const auto& entry : *reusable_workers) {
            const Worker& worker = entry.second;
            NodeResources& node = node_lookup(cluster.nodes, worker.allocation.node);
            // Check that this worker's allocation is still feasible.
            if (!node.can_allocate(worker.allocation)) {
                continue;
            }

            const float current_frag = estimate_fragmentation_on_node(node, workload);

            allocate_expect(node, worker.allocation);
            const float new_frag = estimate_fragmentation_on_node(node, workload);
            // Note: for a reused worker the remaining resources are the used ones (Rust used_pool), unlike the fresh
            // allocations below, which use free_pool.
            const float new_remaining_resources = node.used_pool().total_num();
            node.release_allocation(worker.allocation);

            FragmentationResult result;
            result.fragmentation_before = current_frag;
            result.fragmentation_after = new_frag;
            result.node_remaining_resources = new_remaining_resources;
            result.worker_allocation = worker.allocation;
            result.has_maybe_reused_worker = true;
            result.maybe_reused_worker = worker;
            results.push_back(result);
        }
    }

    // Then every fresh allocation on every node that can take the shape.
    for (auto& entry : cluster.nodes) {
        const std::string& node_id = entry.first;
        NodeResources& node = entry.second;

        if (!node_can_allocate(node, shape)) {
            continue;
        }

        const float current_frag = estimate_fragmentation_on_node(node, workload);
        const std::vector<WorkerResources> possible_allocations = find_possible_allocations_on_node(node, shape, node_id);

        for (const WorkerResources& allocation : possible_allocations) {
            allocate_expect(node, allocation);
            const float new_frag = estimate_fragmentation_on_node(node, workload);
            const float new_remaining_resources = node.free_pool().total_num();
            node.release_allocation(allocation);

            FragmentationResult result;
            result.fragmentation_before = current_frag;
            result.fragmentation_after = new_frag;
            result.node_remaining_resources = new_remaining_resources;
            result.worker_allocation = allocation;
            result.has_maybe_reused_worker = false;
            results.push_back(result);
        }
    }

    if (results.empty()) {
        return FragmentationAllocationResult();
    }

    // Rust min_by: the first of several equal minima is kept.
    std::size_t best = 0;
    for (std::size_t i = 1; i < results.size(); ++i) {
        if (compare_costs(results[best], results[i], worker_reuse_fragmentation_equivalent) > 0) {
            best = i;
        }
    }

    FragmentationAllocationResult out;
    out.did_allocate = true;
    out.has_resources = true;
    out.resources = results[best].worker_allocation;
    out.has_reused_worker = results[best].is_reused_worker();
    out.reused_worker = results[best].maybe_reused_worker;
    return out;
}

std::string find_worker_to_delete_using_fragmentation_gradient_descent(
    ClusterResources& cluster, const Workload& workload, const std::map<std::string, Worker>& potential_workers) {
    if (potential_workers.empty()) {
        panic("assertion failed: !potential_workers.is_empty()");
    }

    struct CandidateCost {
        float frag_delta;
        float used_resources_before;
        std::string worker_id;
    };
    std::vector<CandidateCost> changes;

    // Evaluate the fragmentation impact of removing each candidate worker.
    for (const auto& entry : potential_workers) {
        const Worker& worker = entry.second;
        NodeResources& node = node_lookup(cluster.nodes, worker.allocation.node);

        const float frag_before = estimate_fragmentation_on_node(node, workload);
        const float used_resources_before = node.used_pool().total_num();

        // Simulate the removal, then put the worker back so the cluster is unchanged.
        node.release_allocation(worker.allocation);
        const float frag_after = estimate_fragmentation_on_node(node, workload);
        allocate_expect(node, worker.allocation);

        CandidateCost candidate;
        candidate.frag_delta = frag_after - frag_before;
        candidate.used_resources_before = used_resources_before;
        candidate.worker_id = entry.first;
        changes.push_back(candidate);
    }

    // Lowest delta wins; on a tie, the node with more resources in use (key (delta, -used)).
    std::size_t best = 0;
    for (std::size_t i = 1; i < changes.size(); ++i) {
        const CandidateCost& a = changes[best];
        const CandidateCost& b = changes[i];
        if (cmp_pair(a.frag_delta, -a.used_resources_before, b.frag_delta, -b.used_resources_before) > 0) {
            best = i;
        }
    }
    return changes[best].worker_id;
}

namespace {

// Rust Option<String> ordering: None < Some, and Some compares the strings.
bool node_name_less(const NodeResources& a, const NodeResources& b) {
    if (a.has_name != b.has_name) {
        return !a.has_name;
    }
    if (!a.has_name) {
        return false;
    }
    return a.name < b.name;
}

}  // namespace

SpmdNodeMultipleAllocation find_best_allocation_for_spmd_node_multiple(const ClusterResources& cluster,
                                                                       const SpmdNodeMultiple& shape) {
    const std::size_t num_nodes_needed = shape.num_nodes_needed();
    const WorkerShape node_multiple_shape = WorkerShape::make_spmd_node_multiple(shape);

    // Nodes that can take the shape, i.e. completely unallocated nodes.
    std::vector<const NodeResources*> potential_nodes;
    for (const auto& entry : cluster.nodes) {
        if (node_can_allocate(entry.second, node_multiple_shape)) {
            potential_nodes.push_back(&entry.second);
        }
    }

    SpmdNodeMultipleAllocation out;
    if (potential_nodes.size() < num_nodes_needed) {
        return out;
    }

    // Stable sort by name, as Rust's sort_by.
    std::stable_sort(potential_nodes.begin(), potential_nodes.end(),
                     [](const NodeResources* a, const NodeResources* b) { return node_name_less(*a, *b); });

    for (std::size_t i = 0; i < num_nodes_needed; ++i) {
        const NodeResources& node = *potential_nodes[i];
        if (!node.has_name) {
            panic("called `Option::unwrap()` on a `None` value");
        }
        WorkerResources allocation;
        allocation.node = node.name;
        allocation.cpus = shape.num_cpus_needed_per_node();
        for (std::size_t offset = 0; offset < node.gpus.size(); ++offset) {
            allocation.gpus.push_back(GpuAllocation(offset, FixedUtil::one()));
        }
        out.worker_allocations.push_back(allocation);
    }
    return out;
}

std::string find_worker_group_to_delete_for_spmd_node_multiple(
    ClusterResources& /*cluster*/, const SpmdNodeMultiple& /*shape*/,
    const std::map<std::string, WorkerGroup>& potential_worker_groups) {
    // Rust returns an arbitrary key (HashMap keys().next()). This port returns the smallest one.
    if (potential_worker_groups.empty()) {
        panic("non-empty");
    }
    return potential_worker_groups.begin()->first;
}

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
