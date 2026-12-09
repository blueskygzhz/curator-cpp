// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/fragmentation_allocation_algorithms.rs (its
// #[cfg(test)] module). One check function per Rust #[test], same name, same expected values as the Rust asserts.
// Rust init() (env_logger) is not ported.

#include "curator/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

using curator::cosmos_xenna::scheduling::calculate_unallocatable_gpus_fragment_for_shape_on_node;
using curator::cosmos_xenna::scheduling::FixedUtil;
using curator::cosmos_xenna::scheduling::ClusterResources;
using curator::cosmos_xenna::scheduling::estimate_fragmentation_on_cluster;
using curator::cosmos_xenna::scheduling::estimate_fragmentation_on_node;
using curator::cosmos_xenna::scheduling::find_best_allocation_for_spmd_node_multiple;
using curator::cosmos_xenna::scheduling::find_best_allocation_using_fragmentation_gradient_descent;
using curator::cosmos_xenna::scheduling::find_possible_allocations_on_node;
using curator::cosmos_xenna::scheduling::find_worker_to_delete_using_fragmentation_gradient_descent;
using curator::cosmos_xenna::scheduling::FragmentationAllocationResult;
using curator::cosmos_xenna::scheduling::gpu_can_be_used_to_allocate;
using curator::cosmos_xenna::scheduling::GpuAllocation;
using curator::cosmos_xenna::scheduling::GpuResources;
using curator::cosmos_xenna::scheduling::node_can_allocate;
using curator::cosmos_xenna::scheduling::NodeResources;
using curator::cosmos_xenna::scheduling::Resources;
using curator::cosmos_xenna::scheduling::SpmdNodeMultiple;
using curator::cosmos_xenna::scheduling::SpmdSmallerThanNodeResources;
using curator::cosmos_xenna::scheduling::Stage;
using curator::cosmos_xenna::scheduling::Uuid;
using curator::cosmos_xenna::scheduling::Worker;
using curator::cosmos_xenna::scheduling::WorkerResources;
using curator::cosmos_xenna::scheduling::WorkerShape;
using curator::cosmos_xenna::scheduling::Workload;

// assert!/assert_eq! equivalents: a failed check throws, the runner records it and moves on.
void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// Rust assert_approx_eq: tolerance 1e-4 (f32).
void assert_approx_eq(float actual, float expected) {
    const float tolerance = 1e-4f;
    check(std::fabs(actual - expected) < tolerance,
          "Expected " + std::to_string(expected) + ", got " + std::to_string(actual) + " (tolerance: 0.0001)");
}

// Rust Resources { gpus, cpus, is_spmd: false }.to_shape(cluster).unwrap()
WorkerShape shape_for(const ClusterResources& cluster, float cpus, float gpus) {
    return Resources(cpus, gpus, false).to_shape(cluster);
}

// Creates a cluster from a list of nodes with sequential string IDs ("0", "1", ...).
ClusterResources cluster_from_nodes(const std::vector<NodeResources>& nodes) {
    std::map<std::string, NodeResources> map;
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        map[std::to_string(i)] = nodes[i];
    }
    return ClusterResources(map);
}

// Creates a fresh GPU with no allocation.
GpuResources fresh_gpu(std::size_t index) {
    return GpuResources(static_cast<std::uint8_t>(index), Uuid::new_v4(), FixedUtil::zero());
}

// Creates a GPU with specific usage.
GpuResources gpu_with_usage(std::size_t index, float used_fraction) {
    return GpuResources(static_cast<std::uint8_t>(index), Uuid::new_v4(), FixedUtil::from_num(used_fraction));
}

// Creates a fresh node with all resources available.
NodeResources fresh_node(const std::string& name, float total_cpus, std::size_t num_gpus) {
    std::vector<GpuResources> gpus;
    for (std::size_t i = 0; i < num_gpus; ++i) {
        gpus.push_back(fresh_gpu(i));
    }
    return NodeResources(FixedUtil::zero(), FixedUtil::from_num(total_cpus), gpus, name);
}

// Creates a node with specific resource usage.
NodeResources node_with_usage(const std::string& name, float used_cpus, float total_cpus,
                              const std::vector<GpuResources>& gpus) {
    return NodeResources(FixedUtil::from_num(used_cpus), FixedUtil::from_num(total_cpus), gpus, name);
}

// Creates a uniform cluster with identical nodes.
ClusterResources uniform_cluster(std::size_t num_nodes, float cpus_per_node, std::size_t gpus_per_node) {
    std::vector<NodeResources> nodes;
    for (std::size_t i = 0; i < num_nodes; ++i) {
        nodes.push_back(fresh_node("node-" + std::to_string(i), cpus_per_node, gpus_per_node));
    }
    return cluster_from_nodes(nodes);
}

// Creates a test worker. gpu_allocs holds (offset, fraction) pairs.
Worker test_worker(const std::string& id, const std::string& stage, const std::string& node, float cpus,
                   const std::vector<std::pair<std::size_t, float>>& gpu_allocs) {
    std::vector<GpuAllocation> gpus;
    for (const auto& alloc : gpu_allocs) {
        gpus.push_back(GpuAllocation(alloc.first, FixedUtil::from_num(alloc.second)));
    }
    return Worker(id, stage, WorkerResources(node, FixedUtil::from_num(cpus), gpus));
}

// Creates a simple workload for testing.
Workload simple_workload(const ClusterResources& cluster) {
    Workload workload;
    workload.stages.push_back(Stage(0.6f, shape_for(cluster, 2.0f, 0.5f)));
    workload.stages.push_back(Stage(0.4f, shape_for(cluster, 4.0f, 1.0f)));
    return workload;
}

// Builds a worker map keyed by worker id (Rust HashMap<String, Worker> from workers.into_iter()).
std::map<std::string, Worker> worker_map_of(const std::vector<Worker>& workers) {
    std::map<std::string, Worker> out;
    for (const Worker& worker : workers) {
        out[worker.id] = worker;
    }
    return out;
}

// --------------------
// Fragmentation Calculation Tests
// --------------------

void test_fragmentation_calculation_cpu_only_shape() {
    // CPU-only shapes should consider all GPU resources as fragmented
    NodeResources node = node_with_usage("test-node", 2.0f, 8.0f,
                                         {gpu_with_usage(0, 0.3f), gpu_with_usage(1, 0.0f)});
    ClusterResources cluster = cluster_from_nodes({node});

    WorkerShape cpu_only_shape = shape_for(cluster, 2.0f, 0.0f);

    float fragmentation = calculate_unallocatable_gpus_fragment_for_shape_on_node(cluster.nodes.at("0"), cpu_only_shape);

    // All available GPU resources (0.7 + 1.0 = 1.7) should be considered fragmented
    assert_approx_eq(fragmentation, 1.7f);
}

void test_fragmentation_calculation_fractional_gpu_shape() {
    // Test fragmentation calculation for fractional GPU requirements
    NodeResources node = node_with_usage("test-node", 0.0f, 8.0f,
                                         {gpu_with_usage(0, 0.5f), gpu_with_usage(1, 0.0f), gpu_with_usage(2, 0.8f)});
    ClusterResources cluster = cluster_from_nodes({node});

    WorkerShape fractional_shape = shape_for(cluster, 2.0f, 0.6f);

    float fragmentation = calculate_unallocatable_gpus_fragment_for_shape_on_node(cluster.nodes.at("0"), fractional_shape);

    // GPU 0 (0.5 available) and GPU 2 (0.2 available) cannot accommodate 0.6 fraction
    // Only GPU 1 (1.0 available) can be used, so 0.5 + 0.2 = 0.7 is fragmented
    assert_approx_eq(fragmentation, 0.7f);
}

void test_fragmentation_calculation_whole_gpu_shape() {
    // Test fragmentation for whole GPU requirements
    NodeResources node = node_with_usage("test-node", 0.0f, 16.0f,
                                         {gpu_with_usage(0, 0.5f), gpu_with_usage(1, 0.0f), gpu_with_usage(2, 0.0f)});
    ClusterResources cluster = cluster_from_nodes({node});

    WorkerShape whole_gpu_shape = shape_for(cluster, 4.0f, 1.0f);

    float fragmentation = calculate_unallocatable_gpus_fragment_for_shape_on_node(cluster.nodes.at("0"), whole_gpu_shape);

    // GPU 0 has 0.5 available but can't be used for whole GPU allocation
    assert_approx_eq(fragmentation, 0.5f);
}

void test_fragmentation_calculation_insufficient_resources() {
    // Test when node cannot allocate the shape at all
    NodeResources node = node_with_usage("test-node", 7.0f, 8.0f, {gpu_with_usage(0, 0.0f)});
    ClusterResources cluster = cluster_from_nodes({node});

    WorkerShape large_shape = shape_for(cluster, 4.0f, 1.0f);

    float fragmentation = calculate_unallocatable_gpus_fragment_for_shape_on_node(cluster.nodes.at("0"), large_shape);

    // All available GPU resources should be considered fragmented
    assert_approx_eq(fragmentation, 1.0f);
}

void test_workload_based_fragmentation_estimation() {
    // Test fragmentation estimation with a realistic workload
    NodeResources node = node_with_usage("test-node", 2.0f, 8.0f, {gpu_with_usage(0, 0.3f), gpu_with_usage(1, 0.0f)});
    ClusterResources cluster = cluster_from_nodes({node});

    Workload workload;
    workload.stages.push_back(Stage(0.7f, shape_for(cluster, 2.0f, 0.5f)));  // 70% of tasks need 0.5 GPU
    workload.stages.push_back(Stage(0.3f, shape_for(cluster, 4.0f, 1.0f)));  // 30% of tasks need 1.0 GPU

    float fragmentation = estimate_fragmentation_on_node(cluster.nodes.at("0"), workload);

    // For 0.5 GPU shape: both GPUs can be used, no fragmentation
    // For 1.0 GPU shape: GPU 0 (0.7 available) cannot be used, so 0.7 is fragmented
    // Weighted average: 0.7 * 0.0 + 0.3 * 0.7 = 0.21
    assert_approx_eq(fragmentation, 0.21f);
}

void test_cluster_fragmentation_aggregation() {
    // Test that cluster fragmentation correctly aggregates node fragmentations
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 8.0f, {gpu_with_usage(0, 0.5f)}),  // 0.5 available
        node_with_usage("node-1", 0.0f, 8.0f, {gpu_with_usage(0, 0.3f)}),  // 0.7 available
    });

    Workload workload;
    // Requires whole GPU
    workload.stages.push_back(Stage(1.0f, shape_for(cluster, 2.0f, 1.0f)));

    float cluster_fragmentation = estimate_fragmentation_on_cluster(cluster, workload);

    // Node 0: 0.5 fragmented (partial GPU can't be used for whole GPU)
    // Node 1: 0.7 fragmented (partial GPU can't be used for whole GPU)
    // Total: 0.5 + 0.7 = 1.2
    assert_approx_eq(cluster_fragmentation, 1.2f);
}

// --------------------
// Allocation Algorithm Tests
// --------------------

void test_allocation_success_fractional_gpu() {
    // Test successful allocation of fractional GPU workload
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);
    Workload workload = simple_workload(cluster);

    WorkerShape shape = shape_for(cluster, 4.0f, 0.5f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(result.did_allocate, "Should successfully allocate");
    check(result.has_resources, "allocation resources");
    const WorkerResources& allocation = result.resources;
    check(allocation.node == "0", "node should be \"0\", got \"" + allocation.node + "\"");
    check(allocation.cpus == FixedUtil::from_num(4.0), "cpus should be 4.0");
    check(allocation.gpus.size() == 1, "gpus.len() should be 1");
    check(allocation.gpus[0].used_fraction == FixedUtil::from_num(0.5), "used_fraction should be 0.5");
}

void test_allocation_success_whole_gpu() {
    // Test successful allocation of whole GPU workload
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);
    Workload workload = simple_workload(cluster);

    WorkerShape shape = shape_for(cluster, 4.0f, 1.0f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(result.did_allocate, "Should successfully allocate");
    check(result.has_resources, "allocation resources");
    const WorkerResources& allocation = result.resources;
    check(allocation.cpus == FixedUtil::from_num(4.0), "cpus should be 4.0");
    check(allocation.gpus.size() == 1, "gpus.len() should be 1");
    check(allocation.gpus[0].used_fraction == FixedUtil::one(), "used_fraction should be ONE");
}

void test_allocation_success_cpu_only() {
    // Test successful allocation of CPU-only workload
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);
    Workload workload = simple_workload(cluster);

    WorkerShape shape = shape_for(cluster, 8.0f, 0.0f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(result.did_allocate, "Should successfully allocate");
    check(result.has_resources, "allocation resources");
    const WorkerResources& allocation = result.resources;
    check(allocation.cpus == FixedUtil::from_num(8.0), "cpus should be 8.0");
    check(allocation.gpus.empty(), "CPU-only should have no GPU allocation");
}

void test_allocation_failure_insufficient_resources() {
    // Test allocation failure when resources are insufficient
    ClusterResources cluster = uniform_cluster(1, 8.0f, 1);
    Workload workload = simple_workload(cluster);

    // Allocate most resources first
    Worker existing_worker = test_worker("existing", "stage", "0", 6.0f, {{0, 0.8f}});
    cluster.allocate(existing_worker.allocation);

    // Try to allocate more than what's available (only 2 CPUs left)
    WorkerShape shape = shape_for(cluster, 4.0f, 0.5f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(!result.did_allocate, "Should fail to allocate");
    check(!result.has_resources, "resources should be None");
}

void test_allocation_prefers_lower_fragmentation() {
    // Test that allocation chooses the option with lower fragmentation impact
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f, {gpu_with_usage(0, 0.3f)}),  // 0.7 available
        node_with_usage("node-1", 0.0f, 16.0f, {gpu_with_usage(0, 0.0f)}),  // 1.0 available
    });

    // Workload that heavily weights whole GPU tasks
    Workload workload;
    workload.stages.push_back(Stage(0.1f, shape_for(cluster, 2.0f, 0.5f)));
    workload.stages.push_back(Stage(0.9f, shape_for(cluster, 4.0f, 1.0f)));  // Most tasks need whole GPU

    WorkerShape shape = shape_for(cluster, 2.0f, 0.5f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(result.has_resources, "allocation resources");
    // Should prefer node-0 because allocating 0.5 on node-1 would fragment the whole GPU
    // that's more valuable for the workload
    check(result.resources.node == "0", "node should be \"0\", got \"" + result.resources.node + "\"");
}

void test_worker_reuse_functionality() {
    // Test that worker reuse works correctly and gets preference
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);
    Workload workload = simple_workload(cluster);

    // Create a reusable worker
    Worker reusable_worker = test_worker("reusable", "stage", "0", 4.0f, {{0, 0.5f}});
    std::map<std::string, Worker> reuse_map;
    reuse_map["reusable"] = reusable_worker;

    WorkerShape shape = shape_for(cluster, 4.0f, 0.5f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, &reuse_map, 1.0f);

    check(result.did_allocate, "Should successfully allocate");
    check(result.has_reused_worker, "Should reuse the worker");
    check(result.reused_worker.id == "reusable", "reused id should be \"reusable\"");
}

void test_worker_reuse_vs_fresh_allocation() {
    // Test that reuse bonus affects allocation decisions
    ClusterResources cluster = uniform_cluster(2, 16.0f, 1);
    Workload workload = simple_workload(cluster);

    // Pre-allocate something on node 0 to make it less attractive
    Worker existing = test_worker("existing", "stage", "0", 8.0f, {{0, 0.5f}});
    cluster.allocate(existing.allocation);

    // Create reusable worker on the less attractive node 0
    Worker reusable_worker = test_worker("reusable", "stage", "0", 4.0f, {});
    std::map<std::string, Worker> reuse_map;
    reuse_map["reusable"] = reusable_worker;

    WorkerShape shape = shape_for(cluster, 4.0f, 0.0f);

    // Without reuse bonus
    FragmentationAllocationResult result_no_bonus =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, &reuse_map, 0.0f);

    // With significant reuse bonus
    FragmentationAllocationResult result_with_bonus =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, &reuse_map, 10.0f);

    // The behavior should be different based on reuse bonus
    const bool no_bonus_reused = result_no_bonus.has_reused_worker;
    const bool with_bonus_reused = result_with_bonus.has_reused_worker;

    // With a large bonus, reuse should be more likely
    check(!no_bonus_reused || with_bonus_reused, "Reuse bonus should make reuse more attractive");
}

// --------------------
// Worker Deletion Tests
// --------------------

void test_worker_deletion_chooses_least_impactful() {
    // Test that deletion algorithm chooses the worker with least fragmentation impact
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);

    // Create workers with different fragmentation impacts
    std::vector<Worker> workers = {
        test_worker("worker1", "stage1", "0", 4.0f, {{0, 0.7f}}),  // Leaves 0.3 on GPU 0
        test_worker("worker2", "stage2", "0", 4.0f, {{1, 0.9f}}),  // Leaves 0.1 on GPU 1
    };

    // Allocate both workers
    for (const Worker& worker : workers) {
        cluster.allocate(worker.allocation);
    }

    // Workload that heavily prefers partial GPU allocations
    Workload workload;
    workload.stages.push_back(Stage(1.0f, shape_for(cluster, 4.0f, 0.3f)));

    std::map<std::string, Worker> worker_map = worker_map_of(workers);

    std::string to_delete = find_worker_to_delete_using_fragmentation_gradient_descent(cluster, workload, worker_map);

    // Should delete worker2 because removing it removes more of a GPU
    check(to_delete == "worker2", "expected worker2, got " + to_delete);
}

void test_worker_deletion_prefers_high_utilization_nodes() {
    // Test tiebreaker: prefer deleting from higher-utilization nodes
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 12.0f, 16.0f, {gpu_with_usage(0, 0.5f)}),  // High CPU usage
        node_with_usage("node-1", 4.0f, 16.0f, {gpu_with_usage(0, 0.5f)}),   // Low CPU usage
    });

    std::vector<Worker> workers = {
        test_worker("worker1", "stage", "0", 2.0f, {{0, 0.3f}}),  // On high-usage node
        test_worker("worker2", "stage", "1", 2.0f, {{0, 0.3f}}),  // On low-usage node
    };

    for (const Worker& worker : workers) {
        cluster.allocate(worker.allocation);
    }

    Workload workload = simple_workload(cluster);
    std::map<std::string, Worker> worker_map = worker_map_of(workers);

    std::string to_delete = find_worker_to_delete_using_fragmentation_gradient_descent(cluster, workload, worker_map);

    // Should prefer deleting from the higher-utilization node
    check(to_delete == "worker1", "expected worker1, got " + to_delete);
}

// --------------------
// Edge Case and Helper Function Tests
// --------------------

void test_gpu_can_be_used_to_allocate_edge_cases() {
    // Test edge cases for GPU allocation feasibility
    ClusterResources cluster = uniform_cluster(1, 16.0f, 1);

    // Test cases: (gpu_usage, shape_gpus, expected_result)
    struct Case {
        float gpu_usage;
        float shape_gpus;
        bool expected;
    };
    const Case test_cases[] = {
        {0.0f, 0.5f, true},   // Fresh GPU can accommodate fractional
        {0.5f, 0.5f, true},   // Exactly fits remaining capacity
        {0.6f, 0.5f, false},  // Insufficient remaining capacity
        {0.0f, 1.0f, true},   // Fresh GPU can accommodate whole GPU
        {0.1f, 1.0f, false},  // Partially used GPU cannot accommodate whole GPU
        {1.0f, 0.5f, false},  // Fully used GPU cannot accommodate anything
    };

    for (const Case& test_case : test_cases) {
        GpuResources gpu = gpu_with_usage(0, test_case.gpu_usage);
        WorkerShape shape = shape_for(cluster, 2.0f, test_case.shape_gpus);

        bool result = gpu_can_be_used_to_allocate(gpu, shape);
        check(result == test_case.expected,
              "GPU usage: " + std::to_string(test_case.gpu_usage) + ", Shape GPUs: " +
                  std::to_string(test_case.shape_gpus) + ", Expected: " + (test_case.expected ? "true" : "false") +
                  ", Got: " + (result ? "true" : "false"));
    }
}

void test_node_can_allocate_cpu_constraints() {
    // Test CPU constraint checking in node allocation feasibility
    NodeResources node = node_with_usage("test", 6.0f, 8.0f, {fresh_gpu(0)});  // 2 CPUs available
    ClusterResources cluster = cluster_from_nodes({node});

    struct Case {
        float cpus;
        float gpus;
        bool expected;
    };
    const Case test_cases[] = {
        {1.0f, 0.5f, true},   // 1 CPU + 0.5 GPU - should fit
        {2.0f, 0.5f, true},   // 2 CPUs + 0.5 GPU - exactly fits
        {3.0f, 0.5f, false},  // 3 CPUs + 0.5 GPU - too many CPUs
        {1.0f, 1.0f, true},   // 1 CPU + 1 GPU - should fit
        {2.0f, 1.0f, true},   // 2 CPUs + 1 GPU - exactly fits
        {3.0f, 1.0f, false},  // 3 CPUs + 1 GPU - too many CPUs
    };

    for (const Case& test_case : test_cases) {
        WorkerShape shape = shape_for(cluster, test_case.cpus, test_case.gpus);

        bool result = node_can_allocate(cluster.nodes.at("0"), shape);
        check(result == test_case.expected,
              "CPUs: " + std::to_string(test_case.cpus) + ", GPUs: " + std::to_string(test_case.gpus) +
                  ", Expected: " + (test_case.expected ? "true" : "false") +
                  ", Got: " + (result ? "true" : "false"));
    }
}

void test_find_possible_allocations_comprehensive() {
    // Test allocation possibility finding for different scenarios
    NodeResources node = node_with_usage("test", 0.0f, 16.0f,
                                         {gpu_with_usage(0, 0.3f),  // 0.7 available
                                          fresh_gpu(1),             // 1.0 available
                                          gpu_with_usage(2, 0.9f)});  // 0.1 available
    ClusterResources cluster = cluster_from_nodes({node});
    const NodeResources& n = cluster.nodes.at("0");

    // CPU-only allocation
    WorkerShape cpu_shape = shape_for(cluster, 4.0f, 0.0f);
    std::vector<WorkerResources> cpu_allocs = find_possible_allocations_on_node(n, cpu_shape, "0");
    check(cpu_allocs.size() == 1, "cpu-only: expected 1 allocation");
    check(cpu_allocs[0].gpus.empty(), "cpu-only: no GPU allocation");

    // Fractional GPU allocation - should find allocations on GPUs 0 and 1
    WorkerShape frac_shape = shape_for(cluster, 2.0f, 0.5f);
    std::vector<WorkerResources> frac_allocs = find_possible_allocations_on_node(n, frac_shape, "0");
    check(frac_allocs.size() == 2, "fractional: expected 2 allocations");  // Can allocate on GPU 0 and GPU 1

    // Whole GPU allocation - should only find allocation on GPU 1
    WorkerShape whole_shape = shape_for(cluster, 4.0f, 1.0f);
    std::vector<WorkerResources> whole_allocs = find_possible_allocations_on_node(n, whole_shape, "0");
    check(whole_allocs.size() == 1, "whole: expected 1 allocation");  // Only GPU 1 is fully available
    check(whole_allocs[0].gpus[0].offset == 1, "whole: expected GPU offset 1");
}

void test_allocation_with_no_available_nodes() {
    // Test allocation when no nodes can satisfy the request
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 15.0f, 16.0f, {gpu_with_usage(0, 1.0f)}),  // Almost full
        node_with_usage("node-1", 14.0f, 16.0f, {gpu_with_usage(0, 0.9f)}),  // Almost full
    });

    Workload workload = simple_workload(cluster);
    WorkerShape large_shape = shape_for(cluster, 8.0f, 1.0f);  // More CPUs than available on any node

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, large_shape, nullptr, 0.0f);

    check(!result.did_allocate, "Should fail when no nodes can satisfy request");
    check(!result.has_resources, "resources should be None");
    check(!result.has_reused_worker, "reused_worker should be None");
}

void test_empty_workload_fragmentation() {
    // Test fragmentation calculation with empty workload
    NodeResources node = fresh_node("test", 8.0f, 2);
    ClusterResources cluster = cluster_from_nodes({node});
    Workload empty_workload;

    float fragmentation = estimate_fragmentation_on_node(cluster.nodes.at("0"), empty_workload);
    assert_approx_eq(fragmentation, 0.0f);

    float cluster_fragmentation = estimate_fragmentation_on_cluster(cluster, empty_workload);
    assert_approx_eq(cluster_fragmentation, 0.0f);
}

void test_allocation_prefers_less_utilized_nodes() {
    // Test that allocation prefers nodes with more available resources
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 12.0f, 16.0f, {fresh_gpu(0)}),  // High CPU usage
        node_with_usage("node-1", 2.0f, 16.0f, {fresh_gpu(0)}),   // Low CPU usage
    });

    Workload workload = simple_workload(cluster);
    WorkerShape shape = shape_for(cluster, 2.0f, 0.0f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, nullptr, 0.0f);

    check(result.has_resources, "allocation resources");
    // Should prefer the less utilized node (node-1)
    check(result.resources.node == "1", "node should be \"1\", got \"" + result.resources.node + "\"");
}

// --------------------
// Weird Shapes and Complex Fragmentation Tests
// --------------------

void test_fragmentation_with_tiny_fractional_shapes() {
    // Test fragmentation decisions with very small fractional GPU requirements
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.95f),  // Only 0.05 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
        node_with_usage("node-1", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
    });

    // Workload heavily weighted toward tiny allocations
    Workload workload;
    workload.stages.push_back(Stage(0.8f, shape_for(cluster, 1.0f, 0.05f)));  // Very small allocation
    workload.stages.push_back(Stage(0.2f, shape_for(cluster, 4.0f, 1.0f)));   // Full GPU

    WorkerShape tiny_shape = shape_for(cluster, 1.0f, 0.05f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, tiny_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate tiny shape");
    const WorkerResources& allocation = result.resources;

    // Should prefer node-0 GPU-0 because it can exactly fit the tiny requirement
    // without fragmenting a full GPU that's more valuable for the workload
    check(allocation.node == "0", "node should be \"0\", got \"" + allocation.node + "\"");
    check(allocation.gpus[0].offset == 0, "GPU offset should be 0");
}

void test_fragmentation_with_large_fractional_shapes() {
    // Test with shapes that require most of a GPU but not all
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.1f),  // 0.9 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
        node_with_usage("node-1", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
    });

    // Workload that prefers whole GPUs
    Workload workload;
    workload.stages.push_back(Stage(0.2f, shape_for(cluster, 4.0f, 0.9f)));  // Large fractional
    workload.stages.push_back(Stage(0.8f, shape_for(cluster, 4.0f, 1.0f)));  // Whole GPU

    WorkerShape large_frac_shape = shape_for(cluster, 4.0f, 0.9f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, large_frac_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate large fractional shape");
    const WorkerResources& allocation = result.resources;

    // Should prefer node-0 GPU-0 because it already has some usage,
    // preserving the full GPUs for whole GPU allocations
    check(allocation.node == "0", "node should be \"0\", got \"" + allocation.node + "\"");
    check(allocation.gpus[0].offset == 0, "GPU offset should be 0");
}

void test_deletion_with_asymmetric_gpu_usage() {
    // Test deletion decisions when workers have very different GPU usage patterns
    ClusterResources cluster = uniform_cluster(1, 32.0f, 4);

    std::vector<Worker> workers = {
        test_worker("tiny_user", "stage", "0", 2.0f, {{0, 0.1f}}),                  // Uses 10% of GPU 0
        test_worker("medium_user", "stage", "0", 4.0f, {{1, 0.5f}}),               // Uses 50% of GPU 1
        test_worker("large_user", "stage", "0", 6.0f, {{2, 0.9f}}),                // Uses 90% of GPU 2
        test_worker("multi_user", "stage", "0", 8.0f, {{3, 0.3f}, {0, 0.2f}}),     // Uses multiple GPUs
    };

    for (const Worker& worker : workers) {
        cluster.allocate(worker.allocation);
    }

    // Workload that heavily prefers large allocations
    Workload workload;
    workload.stages.push_back(Stage(0.1f, shape_for(cluster, 2.0f, 0.2f)));
    workload.stages.push_back(Stage(0.9f, shape_for(cluster, 6.0f, 0.8f)));

    std::map<std::string, Worker> worker_map = worker_map_of(workers);

    std::string to_delete = find_worker_to_delete_using_fragmentation_gradient_descent(cluster, workload, worker_map);

    // Should delete one of the workers - verify it's a valid choice
    const std::vector<std::string> valid = {"tiny_user", "medium_user", "large_user", "multi_user"};
    check(std::find(valid.begin(), valid.end(), to_delete) != valid.end(),
          "Should delete a valid worker, got: " + to_delete);
}

void test_allocation_with_fragmented_multi_gpu_requirements() {
    // Test allocation of multi-GPU shapes when cluster is fragmented
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 32.0f,
                        {gpu_with_usage(0, 0.5f),  // 0.5 available
                         gpu_with_usage(1, 0.0f),  // 1.0 available
                         gpu_with_usage(2, 0.8f)}),  // 0.2 available
        node_with_usage("node-1", 0.0f, 32.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f),  // 1.0 available
                         gpu_with_usage(2, 0.0f)}),  // 1.0 available
    });

    Workload workload;
    workload.stages.push_back(Stage(0.3f, shape_for(cluster, 4.0f, 1.0f)));
    workload.stages.push_back(Stage(0.7f, shape_for(cluster, 8.0f, 2.0f)));

    WorkerShape multi_gpu_shape = shape_for(cluster, 8.0f, 2.0f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, multi_gpu_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate multi-GPU shape");
    const WorkerResources& allocation = result.resources;

    // Should prefer node-1 because it has more contiguous whole GPUs available
    check(allocation.node == "1", "node should be \"1\", got \"" + allocation.node + "\"");
    check(allocation.gpus.size() == 2, "gpus.len() should be 2");

    // Both GPUs should be fully allocated
    for (const GpuAllocation& gpu_alloc : allocation.gpus) {
        check(gpu_alloc.used_fraction == FixedUtil::one(), "used_fraction should be ONE");
    }
}

void test_cpu_heavy_vs_gpu_heavy_workload_decisions() {
    // Test allocation decisions with workloads that have very different CPU/GPU ratios
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("cpu-heavy", 8.0f, 64.0f, {gpu_with_usage(0, 0.0f)}),  // Lots of CPU available
        node_with_usage("gpu-heavy", 60.0f, 64.0f, {gpu_with_usage(0, 0.0f)}),  // Little CPU available
    });

    // CPU-heavy workload
    Workload cpu_workload;
    cpu_workload.stages.push_back(Stage(0.8f, shape_for(cluster, 16.0f, 0.1f)));  // High CPU requirement
    cpu_workload.stages.push_back(Stage(0.2f, shape_for(cluster, 32.0f, 0.0f)));  // CPU-only

    WorkerShape cpu_shape = shape_for(cluster, 16.0f, 0.1f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, cpu_workload, cpu_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate CPU-heavy shape");

    // Should allocate to one of the available nodes
    check(result.resources.node == "0", "node should be \"0\", got \"" + result.resources.node + "\"");
}

void test_spmd_smaller_than_node_fragmentation() {
    // Test SPMD allocation that uses part of a node
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 32.0f,
                        {gpu_with_usage(0, 0.5f),  // Partially used
                         gpu_with_usage(1, 0.0f),  // Available
                         gpu_with_usage(2, 0.0f),  // Available
                         gpu_with_usage(3, 0.0f)}),  // Available
        node_with_usage("node-1", 0.0f, 32.0f,
                        {gpu_with_usage(0, 0.0f),  // All available
                         gpu_with_usage(1, 0.0f),
                         gpu_with_usage(2, 0.0f),
                         gpu_with_usage(3, 0.0f)}),
    });

    // Workload with mix of SPMD and regular tasks
    Workload workload;
    workload.stages.push_back(Stage(0.4f, WorkerShape::make_spmd_smaller_than_node(
                                              SpmdSmallerThanNodeResources(2, FixedUtil::from_num(4.0), 4))));
    workload.stages.push_back(Stage(0.6f, shape_for(cluster, 4.0f, 1.0f)));

    WorkerShape spmd_shape =
        WorkerShape::make_spmd_smaller_than_node(SpmdSmallerThanNodeResources(2, FixedUtil::from_num(4.0), 4));

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, spmd_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate SPMD shape");
    const WorkerResources& allocation = result.resources;

    // SPMD smaller than node allocates the requested number of GPUs
    check(allocation.gpus.size() >= 2, "Should allocate at least 2 GPUs");
    // Should allocate to one of the available nodes
    check(allocation.node == "1", "node should be \"1\", got \"" + allocation.node + "\"");
}

void test_extreme_workload_skew_allocation_decisions() {
    // Test with extremely skewed workload frequencies
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.1f),  // 0.9 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
        node_with_usage("node-1", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
    });

    // Extremely skewed workload - 99% tiny tasks, 1% large tasks
    Workload skewed_workload;
    skewed_workload.stages.push_back(Stage(0.99f, shape_for(cluster, 1.0f, 0.05f)));
    skewed_workload.stages.push_back(Stage(0.01f, shape_for(cluster, 4.0f, 1.0f)));

    WorkerShape tiny_shape = shape_for(cluster, 1.0f, 0.05f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, skewed_workload, tiny_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate with skewed workload");
    const WorkerResources& allocation = result.resources;

    // With such extreme skew toward tiny tasks, should prefer using the already
    // partially allocated GPU rather than fragmenting a fresh one
    check(allocation.node == "0", "node should be \"0\", got \"" + allocation.node + "\"");
    check(allocation.gpus[0].offset == 0, "GPU offset should be 0");
}

// --------------------
// Multi-GPU and SPMD Tests
// --------------------

void test_multi_gpu_allocation() {
    // Test allocation of multi-GPU workloads
    ClusterResources cluster = uniform_cluster(1, 32.0f, 4);
    Workload workload = simple_workload(cluster);

    WorkerShape multi_gpu_shape = shape_for(cluster, 8.0f, 2.0f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, multi_gpu_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should successfully allocate multi-GPU workload");
    const WorkerResources& allocation = result.resources;
    check(allocation.gpus.size() == 2, "gpus.len() should be 2");
    for (const GpuAllocation& gpu_alloc : allocation.gpus) {
        check(gpu_alloc.used_fraction == FixedUtil::one(), "used_fraction should be ONE");
    }
}

void test_spmd_node_multiple_allocation() {
    // Test SPMD allocation that spans multiple nodes
    ClusterResources cluster = uniform_cluster(4, 32.0f, 2);  // 4 nodes, 2 GPUs each

    SpmdNodeMultiple spmd_shape(4, FixedUtil::from_num(4.0), 2);  // Total 4 GPUs needed, 2 GPUs per node

    auto result = find_best_allocation_for_spmd_node_multiple(cluster, spmd_shape);

    check(result.worker_allocations.size() == 2, "Should use 2 nodes");
    for (const WorkerResources& allocation : result.worker_allocations) {
        check(allocation.gpus.size() == 2, "Each node contributes 2 GPUs");
        check(allocation.cpus == FixedUtil::from_num(8.0), "8 CPUs (4 CPUs per GPU * 2 GPUs)");
    }
}

void test_spmd_node_multiple_insufficient_nodes() {
    // Test SPMD allocation when insufficient nodes are available
    ClusterResources cluster = uniform_cluster(1, 32.0f, 2);  // Only 1 node available

    SpmdNodeMultiple spmd_shape(4, FixedUtil::from_num(4.0), 2);  // Needs 2 nodes

    auto result = find_best_allocation_for_spmd_node_multiple(cluster, spmd_shape);

    check(result.worker_allocations.empty(), "Should fail when insufficient nodes");
}

void test_spmd_smaller_than_node_allocation_uses_correct_gpu_count() {
    // Test that SpmdSmallerThanNode uses num_gpu_actors_in_group, not num_gpus_in_node
    // This is a regression test for a bug where it was using num_gpus_in_node incorrectly

    // Create a node with 8 GPUs (simulating the bug scenario)
    NodeResources node = fresh_node("test-node", 32.0f, 8);
    ClusterResources cluster = cluster_from_nodes({node});

    // Create an SPMD shape requesting only 2 GPUs (not all 8)
    WorkerShape spmd_shape =
        WorkerShape::make_spmd_smaller_than_node(SpmdSmallerThanNodeResources(2, FixedUtil::from_num(4.0), 8));

    // Find possible allocations
    std::vector<WorkerResources> allocations = find_possible_allocations_on_node(cluster.nodes.at("0"), spmd_shape, "0");

    // Should get exactly one allocation
    check(allocations.size() == 1, "Should find exactly one allocation");

    const WorkerResources& allocation = allocations[0];

    // Critical assertion: Should only allocate 2 GPUs, not 8
    check(allocation.gpus.size() == 2, "Should allocate exactly 2 GPUs (num_gpu_actors_in_group), not 8 (num_gpus_in_node)");

    // Verify the GPUs are fully allocated
    for (const GpuAllocation& gpu_alloc : allocation.gpus) {
        check(gpu_alloc.used_fraction == FixedUtil::one(), "Each GPU should be fully allocated");
    }

    // Verify CPU allocation (2 GPUs * 4 CPUs per actor = 8 CPUs)
    check(allocation.cpus == FixedUtil::from_num(8.0), "Should allocate 8 CPUs (2 actors * 4 CPUs per actor)");

    // Verify the allocated GPUs are the first ones (indices 0 and 1)
    check(allocation.gpus[0].offset == 0, "first GPU offset should be 0");
    check(allocation.gpus[1].offset == 1, "second GPU offset should be 1");
}

void test_spmd_smaller_than_node_gradient_descent_allocation() {
    // Test that the full fragmentation gradient descent algorithm correctly allocates
    // SpmdSmallerThanNode with the right number of GPUs

    // Create a cluster with one node having 8 GPUs
    ClusterResources cluster = uniform_cluster(1, 64.0f, 8);

    // Create a workload that includes SPMD tasks
    Workload workload;
    workload.stages.push_back(Stage(0.5f, WorkerShape::make_spmd_smaller_than_node(
                                              SpmdSmallerThanNodeResources(2, FixedUtil::from_num(4.0), 8))));
    workload.stages.push_back(Stage(0.5f, shape_for(cluster, 4.0f, 1.0f)));

    // Create the SPMD shape to allocate
    WorkerShape spmd_shape =
        WorkerShape::make_spmd_smaller_than_node(SpmdSmallerThanNodeResources(2, FixedUtil::from_num(4.0), 8));

    // Use the fragmentation gradient descent algorithm
    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, spmd_shape, nullptr, 0.0f);

    // Should successfully allocate
    check(result.did_allocate, "Should successfully allocate SPMD shape");

    const WorkerResources allocation = result.resources;

    // Critical assertion: Should allocate exactly 2 GPUs, not 8
    check(allocation.gpus.size() == 2, "Should allocate exactly 2 GPUs (num_gpu_actors_in_group), not 8 (num_gpus_in_node)");

    // Verify each GPU is fully allocated
    for (const GpuAllocation& gpu_alloc : allocation.gpus) {
        check(gpu_alloc.used_fraction == FixedUtil::one(), "Each GPU should be fully allocated for SPMD");
    }

    // Verify CPU allocation
    check(allocation.cpus == FixedUtil::from_num(8.0), "Should allocate 8 CPUs (2 actors * 4 CPUs per actor)");

    // Now allocate the worker and verify we can still allocate more
    cluster.allocate(allocation);

    // Should still have 6 GPUs available
    std::size_t remaining_gpus = 0;
    for (const GpuResources& gpu : cluster.nodes.at("0").gpus) {
        if (gpu.is_fully_unallocated()) {
            ++remaining_gpus;
        }
    }
    check(remaining_gpus == 6, "Should have 6 GPUs remaining after allocating 2");

    // Try to allocate another 2-GPU SPMD task
    FragmentationAllocationResult result2 =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, spmd_shape, nullptr, 0.0f);

    check(result2.did_allocate, "Should be able to allocate another 2-GPU SPMD task");

    const WorkerResources& allocation2 = result2.resources;
    check(allocation2.gpus.size() == 2, "Second allocation should also use exactly 2 GPUs");
}

void test_complex_mixed_workload_scenario() {
    // Integration test with a complex, realistic scenario
    ClusterResources cluster = uniform_cluster(3, 64.0f, 4);

    // Pre-allocate some resources to create fragmentation
    std::vector<Worker> existing_workers = {
        test_worker("existing1", "stage", "0", 16.0f, {{0, 0.3f}, {1, 0.7f}}),
        test_worker("existing2", "stage", "1", 32.0f, {{0, 1.0f}, {1, 1.0f}}),
        test_worker("existing3", "stage", "2", 8.0f, {{0, 0.5f}}),
    };

    for (const Worker& worker : existing_workers) {
        cluster.allocate(worker.allocation);
    }

    // Complex workload with multiple stage types
    Workload workload;
    workload.stages.push_back(Stage(0.4f, shape_for(cluster, 4.0f, 0.5f)));
    workload.stages.push_back(Stage(0.3f, shape_for(cluster, 8.0f, 1.0f)));
    workload.stages.push_back(Stage(0.2f, shape_for(cluster, 16.0f, 2.0f)));
    workload.stages.push_back(Stage(0.1f, shape_for(cluster, 8.0f, 0.0f)));

    // Try to allocate a new fractional GPU workload
    WorkerShape new_shape = shape_for(cluster, 6.0f, 0.7f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, new_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should find allocation in complex scenario");
    const WorkerResources& allocation = result.resources;

    // Verify the allocation is valid
    check(allocation.cpus == FixedUtil::from_num(6.0), "cpus should be 6.0");
    check(allocation.gpus.size() == 1, "gpus.len() should be 1");
    check(allocation.gpus[0].used_fraction == FixedUtil::from_num(0.7), "used_fraction should be 0.7");

    // Should allocate to one of the available nodes
    check(allocation.node == "0" || allocation.node == "1" || allocation.node == "2",
          "Should allocate to a valid node, got: " + allocation.node);
}

void test_worker_reuse_with_fragmentation_considerations() {
    // Test that worker reuse considers fragmentation impact
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.8f),  // 0.2 available - bad for most workloads
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available - good for most workloads
        node_with_usage("node-1", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
    });

    // Workload that prefers larger allocations
    Workload workload;
    workload.stages.push_back(Stage(0.2f, shape_for(cluster, 2.0f, 0.2f)));
    workload.stages.push_back(Stage(0.8f, shape_for(cluster, 6.0f, 0.8f)));

    // Create reusable workers - one on the fragmented GPU, one on fresh node
    Worker reusable_fragmented = test_worker("fragmented", "stage", "0", 2.0f, {{0, 0.2f}});
    Worker reusable_fresh = test_worker("fresh", "stage", "1", 2.0f, {{0, 0.2f}});

    std::map<std::string, Worker> reuse_map;
    reuse_map["fragmented"] = reusable_fragmented;
    reuse_map["fresh"] = reusable_fresh;

    WorkerShape shape = shape_for(cluster, 2.0f, 0.2f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, shape, &reuse_map, 0.1f);

    check(result.did_allocate, "Should allocate with reuse consideration");

    if (result.has_reused_worker) {
        // Should prefer reusing the fragmented worker to avoid further fragmenting fresh GPUs
        check(result.reused_worker.id == "fragmented", "reused id should be \"fragmented\"");
    }
}

void test_deletion_with_cpu_constraints() {
    // Test deletion when both GPU and CPU constraints matter
    ClusterResources cluster = uniform_cluster(1, 16.0f, 2);

    std::vector<Worker> workers = {
        test_worker("cpu_heavy", "stage", "0", 8.0f, {{0, 0.2f}}),  // High CPU, low GPU
        test_worker("gpu_heavy", "stage", "0", 2.0f, {{1, 0.8f}}),  // Low CPU, high GPU
        test_worker("balanced", "stage", "0", 4.0f, {{0, 0.3f}}),   // Medium both
    };

    for (const Worker& worker : workers) {
        cluster.allocate(worker.allocation);
    }

    // Workload that only needs cpus
    Workload workload;
    workload.stages.push_back(Stage(1.0f, shape_for(cluster, 8.0f, 0.0f)));  // High CPU requirement

    std::map<std::string, Worker> worker_map = worker_map_of(workers);

    std::string to_delete = find_worker_to_delete_using_fragmentation_gradient_descent(cluster, workload, worker_map);

    // Should delete the cpu_heavy worker
    check(to_delete == "cpu_heavy", "expected cpu_heavy, got " + to_delete);
}

void test_fragmentation_with_nearly_full_gpus() {
    // Test allocation decisions when GPUs are nearly full
    ClusterResources cluster = cluster_from_nodes({
        node_with_usage("node-0", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.99f),  // Only 0.01 available
                         gpu_with_usage(1, 0.95f)}),  // Only 0.05 available
        node_with_usage("node-1", 0.0f, 16.0f,
                        {gpu_with_usage(0, 0.0f),  // 1.0 available
                         gpu_with_usage(1, 0.0f)}),  // 1.0 available
    });

    // Workload with very small allocations
    Workload workload;
    workload.stages.push_back(Stage(1.0f, shape_for(cluster, 1.0f, 0.01f)));

    WorkerShape tiny_shape = shape_for(cluster, 1.0f, 0.01f);

    FragmentationAllocationResult result =
        find_best_allocation_using_fragmentation_gradient_descent(cluster, workload, tiny_shape, nullptr, 0.0f);

    check(result.did_allocate, "Should allocate tiny shape");
    const WorkerResources& allocation = result.resources;

    // Should allocate to one of the available nodes
    check(allocation.node == "1", "node should be \"1\", got \"" + allocation.node + "\"");
}

struct TestCase {
    const char* name;
    void (*run)();
};

}  // namespace

int main() {
    const TestCase tests[] = {
        {"test_fragmentation_calculation_cpu_only_shape", test_fragmentation_calculation_cpu_only_shape},
        {"test_fragmentation_calculation_fractional_gpu_shape", test_fragmentation_calculation_fractional_gpu_shape},
        {"test_fragmentation_calculation_whole_gpu_shape", test_fragmentation_calculation_whole_gpu_shape},
        {"test_fragmentation_calculation_insufficient_resources", test_fragmentation_calculation_insufficient_resources},
        {"test_workload_based_fragmentation_estimation", test_workload_based_fragmentation_estimation},
        {"test_cluster_fragmentation_aggregation", test_cluster_fragmentation_aggregation},
        {"test_allocation_success_fractional_gpu", test_allocation_success_fractional_gpu},
        {"test_allocation_success_whole_gpu", test_allocation_success_whole_gpu},
        {"test_allocation_success_cpu_only", test_allocation_success_cpu_only},
        {"test_allocation_failure_insufficient_resources", test_allocation_failure_insufficient_resources},
        {"test_allocation_prefers_lower_fragmentation", test_allocation_prefers_lower_fragmentation},
        {"test_worker_reuse_functionality", test_worker_reuse_functionality},
        {"test_worker_reuse_vs_fresh_allocation", test_worker_reuse_vs_fresh_allocation},
        {"test_worker_deletion_chooses_least_impactful", test_worker_deletion_chooses_least_impactful},
        {"test_worker_deletion_prefers_high_utilization_nodes", test_worker_deletion_prefers_high_utilization_nodes},
        {"test_gpu_can_be_used_to_allocate_edge_cases", test_gpu_can_be_used_to_allocate_edge_cases},
        {"test_node_can_allocate_cpu_constraints", test_node_can_allocate_cpu_constraints},
        {"test_find_possible_allocations_comprehensive", test_find_possible_allocations_comprehensive},
        {"test_allocation_with_no_available_nodes", test_allocation_with_no_available_nodes},
        {"test_empty_workload_fragmentation", test_empty_workload_fragmentation},
        {"test_allocation_prefers_less_utilized_nodes", test_allocation_prefers_less_utilized_nodes},
        {"test_fragmentation_with_tiny_fractional_shapes", test_fragmentation_with_tiny_fractional_shapes},
        {"test_fragmentation_with_large_fractional_shapes", test_fragmentation_with_large_fractional_shapes},
        {"test_deletion_with_asymmetric_gpu_usage", test_deletion_with_asymmetric_gpu_usage},
        {"test_allocation_with_fragmented_multi_gpu_requirements", test_allocation_with_fragmented_multi_gpu_requirements},
        {"test_cpu_heavy_vs_gpu_heavy_workload_decisions", test_cpu_heavy_vs_gpu_heavy_workload_decisions},
        {"test_spmd_smaller_than_node_fragmentation", test_spmd_smaller_than_node_fragmentation},
        {"test_extreme_workload_skew_allocation_decisions", test_extreme_workload_skew_allocation_decisions},
        {"test_multi_gpu_allocation", test_multi_gpu_allocation},
        {"test_spmd_node_multiple_allocation", test_spmd_node_multiple_allocation},
        {"test_spmd_node_multiple_insufficient_nodes", test_spmd_node_multiple_insufficient_nodes},
        {"test_spmd_smaller_than_node_allocation_uses_correct_gpu_count",
         test_spmd_smaller_than_node_allocation_uses_correct_gpu_count},
        {"test_spmd_smaller_than_node_gradient_descent_allocation", test_spmd_smaller_than_node_gradient_descent_allocation},
        {"test_complex_mixed_workload_scenario", test_complex_mixed_workload_scenario},
        {"test_worker_reuse_with_fragmentation_considerations", test_worker_reuse_with_fragmentation_considerations},
        {"test_deletion_with_cpu_constraints", test_deletion_with_cpu_constraints},
        {"test_fragmentation_with_nearly_full_gpus", test_fragmentation_with_nearly_full_gpus},
    };

    int failures = 0;
    for (const TestCase& test : tests) {
        try {
            test.run();
        } catch (const std::exception& error) {
            ++failures;
            std::cerr << "FAILED " << test.name << ": " << error.what() << '\n';
        }
    }
    const std::size_t total = sizeof tests / sizeof tests[0];
    std::cout << (total - failures) << "/" << total << " fragmentation allocation tests passed\n";
    return failures == 0 ? 0 : 1;
}
