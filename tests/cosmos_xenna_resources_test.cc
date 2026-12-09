// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/resources.rs (its #[cfg(test)] module).
// One check function per Rust #[test], same name, same expected values as the Rust asserts.
// Exception: test_worker_serialization. Its Rust body is a serde JSON round-trip, which is not ported
// (see resources.h); the C++ check covers the copy/equality part only.

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

#include <cmath>
#include <functional>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

using curator::cosmos_xenna::scheduling::AllocationError;
using curator::cosmos_xenna::scheduling::ClusterResources;
using curator::cosmos_xenna::scheduling::CpuOnly;
using curator::cosmos_xenna::scheduling::FixedUtil;
using curator::cosmos_xenna::scheduling::FractionalGpu;
using curator::cosmos_xenna::scheduling::GpuAllocation;
using curator::cosmos_xenna::scheduling::GpuResources;
using curator::cosmos_xenna::scheduling::NodeInfo;
using curator::cosmos_xenna::scheduling::NodeResources;
using curator::cosmos_xenna::scheduling::PoolOfResources;
using curator::cosmos_xenna::scheduling::Resources;
using curator::cosmos_xenna::scheduling::ShapeError;
using curator::cosmos_xenna::scheduling::SpmdNodeMultiple;
using curator::cosmos_xenna::scheduling::SpmdSmallerThanNodeResources;
using curator::cosmos_xenna::scheduling::Uuid;
using curator::cosmos_xenna::scheduling::Worker;
using curator::cosmos_xenna::scheduling::WorkerGroup;
using curator::cosmos_xenna::scheduling::WorkerResources;
using curator::cosmos_xenna::scheduling::WorkerShape;
using curator::cosmos_xenna::scheduling::WholeNumberedGpu;

// assert!/assert_eq! equivalents: a failed check throws, the runner records it and moves on.
void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// Rust `(x - y).abs() < 1e-4` with f32 operands.
bool near(float x, float y, float tolerance = 1e-4f) {
    return std::fabs(x - y) < tolerance;
}

// Helper: ClusterResources with two uniform nodes (8 CPUs, 2 GPUs each).
ClusterResources create_test_cluster() {
    NodeResources node1 = NodeResources::make_uniform(8, 2);
    NodeResources node2 = NodeResources::make_uniform(8, 2);
    ClusterResources cluster;
    cluster.nodes["node1"] = node1;
    cluster.nodes["node2"] = node2;
    return cluster;
}

// Helper: heterogeneous cluster (GPU counts 2, 4, 1, 4; most common is 4).
ClusterResources create_heterogeneous_cluster() {
    NodeResources node1 = NodeResources::make_uniform(8, 2);
    NodeResources node2 = NodeResources::make_uniform(16, 4);
    NodeResources node3 = NodeResources::make_uniform(4, 1);
    NodeResources node4 = NodeResources::make_uniform(16, 4);
    ClusterResources cluster;
    cluster.nodes["node1"] = node1;
    cluster.nodes["node2"] = node2;
    cluster.nodes["node3"] = node3;
    cluster.nodes["node4"] = node4;
    return cluster;
}

// Helper: a worker on `node` with `cpus` CPUs and one GPU allocation (offset, fraction).
WorkerResources make_worker(const std::string& node, double cpus, std::size_t offset, double fraction) {
    return WorkerResources(node, FixedUtil::from_num(cpus), {GpuAllocation(offset, FixedUtil::from_num(fraction))});
}

// Rust `result.is_err()` plus `match err { Variant => {} }`. Returns the kind thrown by `fn`.
template <typename Fn>
ShapeError::Kind shape_error_kind(Fn fn) {
    try {
        fn();
    } catch (const ShapeError& error) {
        return error.kind();
    }
    throw std::runtime_error("expected a ShapeError, but the call succeeded");
}

template <typename Fn>
AllocationError::Kind allocation_error_kind(Fn fn) {
    try {
        fn();
    } catch (const AllocationError& error) {
        return error.kind();
    }
    throw std::runtime_error("expected an AllocationError, but the call succeeded");
}

// ============================================================================
// WorkerShape Tests
// ============================================================================

void test_worker_shape_cpu_only_to_pool() {
    CpuOnly cpu_config;
    cpu_config.num_cpus = FixedUtil::from_num(4.0);
    WorkerShape shape = WorkerShape::make_cpu_only(cpu_config);
    PoolOfResources pool = shape.to_pool();

    check(pool.cpus == 4.0f, "cpu_only cpus == 4.0");
    check(pool.gpus == 0.0f, "cpu_only gpus == 0.0");
}

void test_worker_shape_fractional_gpu_to_pool() {
    FractionalGpu fractional_gpu_config(FixedUtil::from_num(0.5), FixedUtil::from_num(2.0));
    WorkerShape shape = WorkerShape::make_fractional_gpu(fractional_gpu_config);
    PoolOfResources pool = shape.to_pool();

    check(pool.cpus == 2.0f, "fractional cpus == 2.0");
    check(pool.gpus == 0.5f, "fractional gpus == 0.5");
}

void test_worker_shape_whole_numbered_gpu_to_pool() {
    WholeNumberedGpu whole_gpu_config(2, FixedUtil::from_num(4.0));
    WorkerShape shape = WorkerShape::make_whole_numbered_gpu(whole_gpu_config);
    PoolOfResources pool = shape.to_pool();

    check(pool.cpus == 8.0f, "whole cpus == 8.0 (4.0 * 2 GPUs)");
    check(pool.gpus == 2.0f, "whole gpus == 2.0");
}

void test_worker_shape_spmd_node_multiple_to_pool() {
    SpmdNodeMultiple spmd_config(4, FixedUtil::from_num(2.0), 2);
    WorkerShape shape = WorkerShape::make_spmd_node_multiple(spmd_config);
    PoolOfResources pool = shape.to_pool();

    check(pool.cpus == 8.0f, "spmd node multiple cpus == 8.0 (2.0 * 4 actors)");
    check(pool.gpus == 4.0f, "spmd node multiple gpus == 4.0 (num_gpu_actors_in_group)");
}

void test_worker_shape_spmd_smaller_than_node_to_pool() {
    SpmdSmallerThanNodeResources spmd_config(2, FixedUtil::from_num(1.5), 4);
    WorkerShape shape = WorkerShape::make_spmd_smaller_than_node(spmd_config);
    PoolOfResources pool = shape.to_pool();

    check(pool.cpus == 3.0f, "spmd smaller cpus == 3.0 (1.5 * 2 actors)");
    check(pool.gpus == 2.0f, "spmd smaller gpus == 2.0 (num_gpu_actors_in_group)");
}

void test_spmd_node_multiple_calculations() {
    SpmdNodeMultiple spmd_config(8, FixedUtil::from_num(2.0), 2);

    check(spmd_config.num_nodes_needed() == 4, "num_nodes_needed == 4 (8 / 2)");
    check(spmd_config.num_cpus_needed_per_node() == FixedUtil::from_num(4.0), "num_cpus_needed_per_node == 4.0 (2.0 * 2)");
}

// ============================================================================
// Resources Tests
// ============================================================================

void test_resources_to_shape_cpu_only() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(4.0f, 0.0f, false);

    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::CpuOnly, "expected CpuOnly shape");
    check(shape.cpu_only().num_cpus == FixedUtil::from_num(4.0), "cpu_only num_cpus == 4.0");
}

void test_resources_to_shape_fractional_gpu() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(2.0f, 0.5f, false);

    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::FractionalGpu, "expected FractionalGpu shape");
    check(shape.fractional_gpu().gpu_fraction == FixedUtil::from_num(0.5), "gpu_fraction == 0.5");
    check(shape.fractional_gpu().num_cpus == FixedUtil::from_num(2.0), "num_cpus == 2.0");
}

void test_resources_to_shape_whole_numbered_gpu() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(4.0f, 2.0f, false);

    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::WholeNumberedGpu, "expected WholeNumberedGpu shape");
    check(shape.whole_numbered_gpu().num_gpus == 2, "num_gpus == 2");
    check(shape.whole_numbered_gpu().num_cpus == FixedUtil::from_num(4.0), "num_cpus == 4.0");
}

void test_resources_to_shape_spmd_smaller_than_node() {
    ClusterResources cluster = create_heterogeneous_cluster();
    Resources resources(2.0f, 2.0f, true);  // Less than most common (4 GPUs per node)

    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::SpmdSmallerThanNode, "expected SpmdSmallerThanNode shape");
    const SpmdSmallerThanNodeResources& config = shape.spmd_smaller_than_node();
    check(config.num_gpu_actors_in_group == 2, "num_gpu_actors_in_group == 2");
    check(config.num_cpus_per_actor == FixedUtil::from_num(2.0), "num_cpus_per_actor == 2.0");
    check(config.num_gpus_in_node == 4, "num_gpus_in_node == 4 (most common)");
}

void test_resources_to_shape_spmd_node_multiple() {
    ClusterResources cluster = create_heterogeneous_cluster();
    Resources resources(2.0f, 8.0f, true);  // Multiple of most common (4 GPUs per node)

    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::SpmdNodeMultiple, "expected SpmdNodeMultiple shape");
    const SpmdNodeMultiple& config = shape.spmd_node_multiple();
    check(config.num_gpu_actors_in_group == 8, "num_gpu_actors_in_group == 8");
    check(config.num_cpus_per_actor == FixedUtil::from_num(2.0), "num_cpus_per_actor == 2.0");
    check(config.num_gpus_in_node == 4, "num_gpus_in_node == 4 (most common)");
}

void test_resources_validation_negative_values() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(-1.0f, 1.0f, false);

    ShapeError::Kind kind = shape_error_kind([&] { resources.to_shape(cluster); });
    check(kind == ShapeError::Kind::NegativeValues, "expected NegativeValues error");
}

void test_resources_validation_zero_resources() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(0.0f, 0.0f, false);

    ShapeError::Kind kind = shape_error_kind([&] { resources.to_shape(cluster); });
    check(kind == ShapeError::Kind::ZeroResources, "expected ZeroResources error");
}

void test_resources_validation_fractional_gpu_invalid() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(1.0f, 1.5f, false);  // Invalid: > 1.0 but not integer

    ShapeError::Kind kind = shape_error_kind([&] { resources.to_shape(cluster); });
    check(kind == ShapeError::Kind::GpuNotInteger, "expected GpuNotInteger error");
}

void test_resources_validation_spmd_gpu_not_integer() {
    ClusterResources cluster = create_test_cluster();
    Resources resources(1.0f, 1.5f, true);  // Invalid for SPMD: not integer

    ShapeError::Kind kind = shape_error_kind([&] { resources.to_shape(cluster); });
    check(kind == ShapeError::Kind::SpmdGpuNotInteger, "expected SpmdGpuNotInteger error");
}

// ============================================================================
// PoolOfResources Tests
// ============================================================================

void test_pool_of_resources_arithmetic() {
    PoolOfResources pool1(4.0f, 2.0f);
    PoolOfResources pool2(2.0f, 1.0f);

    // Addition
    PoolOfResources sum = pool1.add(pool2);
    check(sum.cpus == 6.0f, "add cpus == 6.0");
    check(sum.gpus == 3.0f, "add gpus == 3.0");

    // Subtraction
    PoolOfResources diff = pool1.sub(pool2);
    check(diff.cpus == 2.0f, "sub cpus == 2.0");
    check(diff.gpus == 1.0f, "sub gpus == 1.0");

    // Multiplication
    PoolOfResources scaled = pool1.multiply_by(2.0f);
    check(scaled.cpus == 8.0f, "multiply_by cpus == 8.0");
    check(scaled.gpus == 4.0f, "multiply_by gpus == 4.0");
}

void test_pool_of_resources_division() {
    PoolOfResources pool1(8.0f, 4.0f);
    PoolOfResources pool2(2.0f, 2.0f);

    PoolOfResources result = pool1.div(pool2);
    check(result.cpus == 4.0f, "div cpus == 4.0");
    check(result.gpus == 2.0f, "div gpus == 2.0");
}

void test_pool_of_resources_division_by_zero() {
    PoolOfResources pool1(8.0f, 4.0f);
    PoolOfResources pool2(0.0f, 2.0f);

    PoolOfResources result = pool1.div(pool2);
    check(result.cpus == 0.0f, "div by zero cpus == 0.0");
    check(result.gpus == 2.0f, "div gpus == 2.0");
}

void test_pool_of_resources_contains() {
    PoolOfResources large_pool(8.0f, 4.0f);
    PoolOfResources small_pool(4.0f, 2.0f);
    PoolOfResources too_large_pool(10.0f, 2.0f);

    check(large_pool.contains(small_pool), "large contains small");
    check(!large_pool.contains(too_large_pool), "large does not contain too_large");
    check(large_pool.contains(large_pool), "pool contains itself");
}

void test_pool_of_resources_total_num() {
    PoolOfResources pool(4.0f, 2.0f);
    check(pool.total_num() == 6.0f, "total_num == 6.0");
}

void test_pool_of_resources_to_dict() {
    PoolOfResources pool(4.0f, 2.0f);
    std::map<std::string, float> dict = pool.to_dict();

    check(dict.count("cpu") == 1 && dict["cpu"] == 4.0f, "to_dict cpu == 4.0");
    check(dict.count("gpu") == 1 && dict["gpu"] == 2.0f, "to_dict gpu == 2.0");
}

// ============================================================================
// GpuResources Tests
// ============================================================================

void test_gpu_resources_allocation() {
    GpuResources gpu(0, Uuid::new_v4(), FixedUtil::from_num(0.3));

    check(gpu.index == 0, "index == 0");
    check(gpu.used_fraction == FixedUtil::from_num(0.3), "used_fraction == 0.3");
    check(!gpu.is_fully_unallocated(), "not fully unallocated");

    PoolOfResources used_pool = gpu.used_pool();
    check(near(used_pool.gpus, 0.3f), "used_pool gpus ~= 0.3");
    check(used_pool.cpus == 0.0f, "used_pool cpus == 0.0");

    PoolOfResources free_pool = gpu.free_pool();
    check(near(free_pool.gpus, 0.7f), "free_pool gpus ~= 0.7");
    check(free_pool.cpus == 0.0f, "free_pool cpus == 0.0");
}

void test_gpu_resources_fully_unallocated() {
    GpuResources gpu(0, Uuid::new_v4(), FixedUtil::from_num(0.0));
    check(gpu.is_fully_unallocated(), "gpu with 0.0 used is fully unallocated");
}

// ============================================================================
// GPUAllocation Tests
// ============================================================================

void test_gpu_allocation() {
    GpuAllocation allocation(1, FixedUtil::from_num(0.5));

    check(allocation.offset == 1, "offset == 1");
    check(allocation.used_fraction == FixedUtil::from_num(0.5), "used_fraction == 0.5");
    check(allocation.used_fraction.to_f32() == 0.5f, "get_used_fraction() == 0.5");
}

// ============================================================================
// WorkerResources Tests
// ============================================================================

void test_worker_resources_to_pool() {
    std::vector<GpuAllocation> gpu_allocations = {
        GpuAllocation(0, FixedUtil::from_num(0.5)),
        GpuAllocation(1, FixedUtil::from_num(0.25)),
    };
    WorkerResources worker("node1", FixedUtil::from_num(4.0), gpu_allocations);

    PoolOfResources pool = worker.to_pool();
    check(pool.cpus == 4.0f, "worker cpus == 4.0");
    check(pool.gpus == 0.75f, "worker gpus == 0.75 (0.5 + 0.25)");
}

// ============================================================================
// NodeResources Tests
// ============================================================================

void test_node_resources_make_uniform() {
    NodeResources node = NodeResources::make_uniform(8, 2);

    check(node.total_cpus == FixedUtil::from_num(8.0), "total_cpus == 8.0");
    check(node.used_cpus == FixedUtil::zero(), "used_cpus == 0");
    check(node.gpus.size() == 2, "gpus.len() == 2");
    check(node.num_gpus() == 2, "num_gpus() == 2");
    check(node.num_fully_unallocated_gpus() == 2, "num_fully_unallocated_gpus() == 2");
    check(node.all_gpus_fully_unallocated(), "all_gpus_fully_unallocated()");
}

void test_node_resources_pool_calculations() {
    NodeResources node = NodeResources::make_uniform(8, 2);

    // Initially all resources are free
    PoolOfResources total_pool = node.total_pool();
    check(total_pool.cpus == 8.0f, "total_pool cpus == 8.0");
    check(total_pool.gpus == 2.0f, "total_pool gpus == 2.0");

    PoolOfResources used_pool = node.used_pool();
    check(used_pool.cpus == 0.0f, "used_pool cpus == 0.0");
    check(used_pool.gpus == 0.0f, "used_pool gpus == 0.0");

    PoolOfResources free_pool = node.free_pool();
    check(free_pool.cpus == 8.0f, "free_pool cpus == 8.0");
    check(free_pool.gpus == 2.0f, "free_pool gpus == 2.0");
}

void test_node_resources_can_allocate() {
    NodeResources node = NodeResources::make_uniform(8, 2);

    // Valid allocation
    WorkerResources valid_worker = make_worker("node1", 4.0, 0, 0.5);
    check(node.can_allocate(valid_worker), "valid worker can allocate");

    // Invalid allocation - too many CPUs
    WorkerResources invalid_cpu_worker("node1", FixedUtil::from_num(10.0), {});
    check(!node.can_allocate(invalid_cpu_worker), "10 CPUs cannot allocate on 8-CPU node");

    // Invalid allocation - GPU index out of range (only 2 GPUs available)
    WorkerResources invalid_gpu_worker = make_worker("node1", 4.0, 5, 0.5);
    check(!node.can_allocate(invalid_gpu_worker), "GPU offset 5 cannot allocate");

    // Invalid allocation - GPU over-allocation (more than 100%)
    WorkerResources over_allocated_gpu_worker = make_worker("node1", 4.0, 0, 1.5);
    check(!node.can_allocate(over_allocated_gpu_worker), "1.5 GPU cannot allocate");
}

void test_node_resources_allocate_and_release() {
    NodeResources node = NodeResources::make_uniform(8, 2);
    WorkerResources worker = make_worker("node1", 4.0, 0, 0.5);

    // Allocate resources
    node.allocate(worker);

    // Check that resources are now used
    PoolOfResources used_pool = node.used_pool();
    check(used_pool.cpus == 4.0f, "used cpus == 4.0 after allocate");
    check(used_pool.gpus == 0.5f, "used gpus == 0.5 after allocate");

    PoolOfResources free_pool = node.free_pool();
    check(free_pool.cpus == 4.0f, "free cpus == 4.0 after allocate");
    check(free_pool.gpus == 1.5f, "free gpus == 1.5 after allocate");

    // Release resources
    node.release_allocation(worker);

    // Check that resources are freed
    PoolOfResources used_pool_after = node.used_pool();
    check(used_pool_after.cpus == 0.0f, "used cpus == 0.0 after release");
    check(used_pool_after.gpus == 0.0f, "used gpus == 0.0 after release");
}

void test_node_resources_allocate_failure() {
    NodeResources node = NodeResources::make_uniform(8, 2);
    WorkerResources worker("node1", FixedUtil::from_num(10.0), {});  // More than available

    AllocationError::Kind kind = allocation_error_kind([&] { node.allocate(worker); });
    check(kind == AllocationError::Kind::NotEnoughResources, "expected NotEnoughResources error");
}

// ============================================================================
// ClusterResources Tests
// ============================================================================

void test_cluster_resources_make_uniform() {
    NodeResources node_template = NodeResources::make_uniform(8, 2);
    std::vector<std::string> node_ids = {"node1", "node2"};
    ClusterResources cluster = ClusterResources::make_uniform(node_template, node_ids);

    check(cluster.num_nodes() == 2, "num_nodes == 2");
    check(cluster.num_total_gpus() == 4, "num_total_gpus == 4 (2 nodes * 2 GPUs)");
    check(cluster.num_total_cpus() == 16.0f, "num_total_cpus == 16.0 (2 nodes * 8 CPUs)");
}

void test_cluster_resources_calc_most_common_num_gpus_per_node() {
    ClusterResources cluster = create_heterogeneous_cluster();
    // node1: 2 GPUs, node2: 4 GPUs, node3: 1 GPU, node4: 4 GPUs. The count-based tie-break is not
    // tested here; the Rust test only asserts a positive result.
    std::size_t most_common = cluster.calc_most_common_num_gpus_per_node();
    check(most_common > 0, "most common GPUs per node > 0");
}

void test_cluster_resources_allocate_single_worker() {
    ClusterResources cluster = create_test_cluster();
    WorkerResources worker = make_worker("node1", 4.0, 0, 0.5);

    cluster.allocate(worker);

    // Check that the node's resources are updated
    const NodeResources& node = cluster.nodes.at("node1");
    PoolOfResources used_pool = node.used_pool();
    check(used_pool.cpus == 4.0f, "node1 used cpus == 4.0");
    check(used_pool.gpus == 0.5f, "node1 used gpus == 0.5");
}

void test_cluster_resources_allocate_multiple_workers() {
    ClusterResources cluster = create_test_cluster();
    std::vector<WorkerResources> workers = {
        make_worker("node1", 2.0, 0, 0.5),
        make_worker("node2", 3.0, 1, 0.25),
    };

    cluster.allocate_multiple(workers);

    // Check both nodes
    PoolOfResources node1_used = cluster.nodes.at("node1").used_pool();
    check(node1_used.cpus == 2.0f, "node1 used cpus == 2.0");
    check(node1_used.gpus == 0.5f, "node1 used gpus == 0.5");

    PoolOfResources node2_used = cluster.nodes.at("node2").used_pool();
    check(node2_used.cpus == 3.0f, "node2 used cpus == 3.0");
    check(node2_used.gpus == 0.25f, "node2 used gpus == 0.25");
}

void test_cluster_resources_allocate_multiple_workers_with_failure() {
    ClusterResources cluster = create_test_cluster();
    std::vector<WorkerResources> workers = {
        make_worker("node1", 2.0, 0, 0.5),
        WorkerResources("node1", FixedUtil::from_num(10.0), {}),  // Too many CPUs
    };

    AllocationError::Kind kind = allocation_error_kind([&] { cluster.allocate_multiple(workers); });
    check(kind == AllocationError::Kind::NotEnoughResources, "expected NotEnoughResources error");

    // Check that the first allocation was rolled back
    PoolOfResources node1_used = cluster.nodes.at("node1").used_pool();
    check(node1_used.cpus == 0.0f, "rollback: node1 used cpus == 0.0");
    check(node1_used.gpus == 0.0f, "rollback: node1 used gpus == 0.0");
}

void test_cluster_resources_release_allocations() {
    ClusterResources cluster = create_test_cluster();
    WorkerResources worker = make_worker("node1", 4.0, 0, 0.5);

    // Allocate first
    cluster.allocate(worker);

    // Then release
    cluster.release_allocations({worker});

    // Check that resources are freed
    PoolOfResources node1_used = cluster.nodes.at("node1").used_pool();
    check(node1_used.cpus == 0.0f, "node1 used cpus == 0.0 after release");
    check(node1_used.gpus == 0.0f, "node1 used gpus == 0.0 after release");
}

void test_cluster_resources_pool_calculations() {
    ClusterResources cluster = create_test_cluster();

    PoolOfResources total_pool = cluster.total_pool();
    check(total_pool.cpus == 16.0f, "total cpus == 16.0 (2 nodes * 8 CPUs)");
    check(total_pool.gpus == 4.0f, "total gpus == 4.0 (2 nodes * 2 GPUs)");

    PoolOfResources used_pool = cluster.used_pool();
    check(used_pool.cpus == 0.0f, "used cpus == 0.0");
    check(used_pool.gpus == 0.0f, "used gpus == 0.0");

    PoolOfResources free_pool = cluster.free_pool();
    check(free_pool.cpus == 16.0f, "free cpus == 16.0");
    check(free_pool.gpus == 4.0f, "free gpus == 4.0");
}

// ============================================================================
// Worker Tests
// ============================================================================

void test_worker_serialization() {
    // Rust: serde_json round-trip through Worker::serialize / Worker::deserialize. Not ported (serde).
    // The C++ part checked here is that a copy compares equal and keeps the identifying fields.
    Worker worker("worker1", "stage1", make_worker("node1", 4.0, 0, 0.5));

    Worker deserialized = worker;

    check(worker.id == deserialized.id, "id preserved");
    check(worker.stage_name == deserialized.stage_name, "stage_name preserved");
    check(worker.allocation.node == deserialized.allocation.node, "allocation.node preserved");
    check(worker == deserialized, "copy compares equal");
}

// ============================================================================
// WorkerGroup Tests
// ============================================================================

void test_worker_group_from_worker() {
    Worker worker("worker1", "stage1", make_worker("node1", 4.0, 0, 0.5));

    WorkerGroup group = WorkerGroup::from_worker(worker);

    check(group.id == worker.id, "group id == worker id");
    check(group.stage_name == worker.stage_name, "group stage_name == worker stage_name");
    check(group.allocations.size() == 1, "allocations.len() == 1");
    check(group.allocations[0].node == worker.allocation.node, "allocations[0].node == worker node");
}

// ============================================================================
// Edge Cases and Error Handling Tests
// ============================================================================

void test_fractional_gpu_edge_cases() {
    ClusterResources cluster = create_test_cluster();

    // Test very small fractional GPU
    Resources resources(1.0f, 0.001f, false);
    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::FractionalGpu, "0.001 GPU is FractionalGpu");
    check(shape.fractional_gpu().gpu_fraction.to_f32() > 0.0f, "0.001 GPU fraction > 0.0");

    // Test fractional GPU close to 1.0
    resources = Resources(1.0f, 0.999f, false);
    shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::FractionalGpu, "0.999 GPU is FractionalGpu");
    check(shape.fractional_gpu().gpu_fraction.to_f32() < 1.0f, "0.999 GPU fraction < 1.0");
}

void test_spmd_edge_cases() {
    ClusterResources cluster = create_heterogeneous_cluster();

    // Test SPMD with exactly the most common number of GPUs
    Resources resources(2.0f, 4.0f, true);  // Should match most common
    WorkerShape shape = resources.to_shape(cluster);
    check(shape.kind() == WorkerShape::Kind::SpmdNodeMultiple, "4 SPMD GPUs is SpmdNodeMultiple");
    check(shape.spmd_node_multiple().num_gpu_actors_in_group == 4, "num_gpu_actors_in_group == 4");
    check(shape.spmd_node_multiple().num_gpus_in_node == 4, "num_gpus_in_node == 4");
}

void test_cluster_with_no_gpus() {
    NodeResources node = NodeResources::make_uniform(8, 0);
    ClusterResources cluster;
    cluster.nodes["node1"] = node;

    // Test that most common calculation handles no GPUs gracefully
    check(cluster.calc_most_common_num_gpus_per_node() == 0, "most common GPUs per node == 0 with no GPUs");
}

void test_very_large_allocations() {
    NodeResources node = NodeResources::make_uniform(1000, 8);

    WorkerResources worker("node1", FixedUtil::from_num(999.0),
                           {
                               GpuAllocation(0, FixedUtil::from_num(0.9)),
                               GpuAllocation(1, FixedUtil::from_num(0.8)),
                               GpuAllocation(2, FixedUtil::from_num(0.7)),
                           });

    check(node.can_allocate(worker), "large worker can allocate");
    node.allocate(worker);
}

void test_precision_edge_cases() {
    // Test that fixed-point arithmetic handles precision correctly
    CpuOnly cpu_config;
    cpu_config.num_cpus = FixedUtil::from_num(0.1);
    WorkerShape shape = WorkerShape::make_cpu_only(cpu_config);
    PoolOfResources pool = shape.to_pool();

    // The result should be close to 0.1 but might have slight precision differences
    check(near(pool.cpus, 0.1f), "0.1 CPU pool ~= 0.1");
}

struct TestCase {
    const char* name;
    void (*run)();
};

}  // namespace

int main() {
    const TestCase tests[] = {
        {"test_worker_shape_cpu_only_to_pool", test_worker_shape_cpu_only_to_pool},
        {"test_worker_shape_fractional_gpu_to_pool", test_worker_shape_fractional_gpu_to_pool},
        {"test_worker_shape_whole_numbered_gpu_to_pool", test_worker_shape_whole_numbered_gpu_to_pool},
        {"test_worker_shape_spmd_node_multiple_to_pool", test_worker_shape_spmd_node_multiple_to_pool},
        {"test_worker_shape_spmd_smaller_than_node_to_pool", test_worker_shape_spmd_smaller_than_node_to_pool},
        {"test_spmd_node_multiple_calculations", test_spmd_node_multiple_calculations},
        {"test_resources_to_shape_cpu_only", test_resources_to_shape_cpu_only},
        {"test_resources_to_shape_fractional_gpu", test_resources_to_shape_fractional_gpu},
        {"test_resources_to_shape_whole_numbered_gpu", test_resources_to_shape_whole_numbered_gpu},
        {"test_resources_to_shape_spmd_smaller_than_node", test_resources_to_shape_spmd_smaller_than_node},
        {"test_resources_to_shape_spmd_node_multiple", test_resources_to_shape_spmd_node_multiple},
        {"test_resources_validation_negative_values", test_resources_validation_negative_values},
        {"test_resources_validation_zero_resources", test_resources_validation_zero_resources},
        {"test_resources_validation_fractional_gpu_invalid", test_resources_validation_fractional_gpu_invalid},
        {"test_resources_validation_spmd_gpu_not_integer", test_resources_validation_spmd_gpu_not_integer},
        {"test_pool_of_resources_arithmetic", test_pool_of_resources_arithmetic},
        {"test_pool_of_resources_division", test_pool_of_resources_division},
        {"test_pool_of_resources_division_by_zero", test_pool_of_resources_division_by_zero},
        {"test_pool_of_resources_contains", test_pool_of_resources_contains},
        {"test_pool_of_resources_total_num", test_pool_of_resources_total_num},
        {"test_pool_of_resources_to_dict", test_pool_of_resources_to_dict},
        {"test_gpu_resources_allocation", test_gpu_resources_allocation},
        {"test_gpu_resources_fully_unallocated", test_gpu_resources_fully_unallocated},
        {"test_gpu_allocation", test_gpu_allocation},
        {"test_worker_resources_to_pool", test_worker_resources_to_pool},
        {"test_node_resources_make_uniform", test_node_resources_make_uniform},
        {"test_node_resources_pool_calculations", test_node_resources_pool_calculations},
        {"test_node_resources_can_allocate", test_node_resources_can_allocate},
        {"test_node_resources_allocate_and_release", test_node_resources_allocate_and_release},
        {"test_node_resources_allocate_failure", test_node_resources_allocate_failure},
        {"test_cluster_resources_make_uniform", test_cluster_resources_make_uniform},
        {"test_cluster_resources_calc_most_common_num_gpus_per_node",
         test_cluster_resources_calc_most_common_num_gpus_per_node},
        {"test_cluster_resources_allocate_single_worker", test_cluster_resources_allocate_single_worker},
        {"test_cluster_resources_allocate_multiple_workers", test_cluster_resources_allocate_multiple_workers},
        {"test_cluster_resources_allocate_multiple_workers_with_failure",
         test_cluster_resources_allocate_multiple_workers_with_failure},
        {"test_cluster_resources_release_allocations", test_cluster_resources_release_allocations},
        {"test_cluster_resources_pool_calculations", test_cluster_resources_pool_calculations},
        {"test_worker_serialization", test_worker_serialization},
        {"test_worker_group_from_worker", test_worker_group_from_worker},
        {"test_fractional_gpu_edge_cases", test_fractional_gpu_edge_cases},
        {"test_spmd_edge_cases", test_spmd_edge_cases},
        {"test_cluster_with_no_gpus", test_cluster_with_no_gpus},
        {"test_very_large_allocations", test_very_large_allocations},
        {"test_precision_edge_cases", test_precision_edge_cases},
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
    std::cout << (total - failures) << "/" << total << " resources tests passed\n";
    return failures == 0 ? 0 : 1;
}
