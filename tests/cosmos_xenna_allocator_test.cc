// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/allocator.rs (its #[cfg(test)] module).
// One check function per Rust #[test], same name, same expected values as the Rust asserts.
// Rust HashMap-based comparisons are ported with ordered maps; where the Rust test checks membership, the
// C++ check does the same (no order is asserted).

#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"

#include <cmath>
#include <cstddef>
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
using curator::cosmos_xenna::scheduling::FixedUtil;
using curator::cosmos_xenna::scheduling::GpuAllocation;
using curator::cosmos_xenna::scheduling::GpuResources;
using curator::cosmos_xenna::scheduling::NodeResources;
using curator::cosmos_xenna::scheduling::Uuid;
using curator::cosmos_xenna::scheduling::Worker;
using curator::cosmos_xenna::scheduling::WorkerAllocator;
using curator::cosmos_xenna::scheduling::WorkerAllocatorError;
using curator::cosmos_xenna::scheduling::WorkerGroup;
using curator::cosmos_xenna::scheduling::WorkerResources;

// assert!/assert_eq! equivalents: a failed check throws, the runner records it and moves on.
void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// assert_eq! on f32 values (the Rust tests compare to_num::<f32>() with exact literals).
void check_f32(float actual, float expected, const char* what) {
    if (!(actual == expected)) {
        throw std::runtime_error(std::string(what) + ": expected " + std::to_string(expected) + ", got " +
                                 std::to_string(actual));
    }
}

// assert_eq! on usize values.
void check_size(std::size_t actual, std::size_t expected, const char* what) {
    if (actual != expected) {
        throw std::runtime_error(std::string(what) + ": expected " + std::to_string(expected) + ", got " +
                                 std::to_string(actual));
    }
}

// Rust `(x - y).abs() < tolerance` on f32 values.
void check_near(float actual, float expected, float tolerance, const char* what) {
    if (!(std::fabs(actual - expected) < tolerance)) {
        throw std::runtime_error(std::string(what) + ": expected about " + std::to_string(expected) + ", got " +
                                 std::to_string(actual));
    }
}

bool contains(const std::string& text, const std::string& needle) { return text.find(needle) != std::string::npos; }

// Runs `action`, which must throw WorkerAllocatorError, and returns the error. Fails the check otherwise.
WorkerAllocatorError expect_allocator_error(const std::function<void()>& action, const char* what) {
    try {
        action();
    } catch (const WorkerAllocatorError& error) {
        return error;
    }
    throw std::runtime_error(std::string(what) + ": expected WorkerAllocatorError");
}

// True for WorkerAllocatorError::Allocation(AllocationError::NotEnoughResources { .. }).
bool is_not_enough_resources(const WorkerAllocatorError& error) {
    return error.kind() == WorkerAllocatorError::Kind::Allocation && error.allocation_error() != nullptr &&
           error.allocation_error()->kind() == AllocationError::Kind::NotEnoughResources;
}

// Rust make_simple_cluster(): node "0" has 8 CPUs and 2 GPUs, node "1" has 4 CPUs and 1 GPU, all unused.
ClusterResources make_simple_cluster() {
    std::map<std::string, NodeResources> nodes;
    NodeResources node0(FixedUtil::zero(), FixedUtil::from_num(8.0),
                        {GpuResources(0, Uuid::new_v4(), FixedUtil::zero()),
                         GpuResources(1, Uuid::new_v4(), FixedUtil::zero())});
    NodeResources node1(FixedUtil::zero(), FixedUtil::from_num(4.0),
                        {GpuResources(0, Uuid::new_v4(), FixedUtil::zero())});
    nodes["0"] = node0;
    nodes["1"] = node1;
    return ClusterResources(nodes);
}

WorkerAllocator make_allocator() { return WorkerAllocator(make_simple_cluster()); }

// Rust wr(node, cpus, gpus): gpus is a list of (offset, fraction).
WorkerResources wr(const std::string& node, float cpus, const std::vector<std::pair<std::size_t, float>>& gpus) {
    std::vector<GpuAllocation> gpu_allocs;
    for (const auto& gpu : gpus) {
        gpu_allocs.push_back(GpuAllocation(gpu.first, FixedUtil::from_num(gpu.second)));
    }
    return WorkerResources(node, FixedUtil::from_num(cpus), gpu_allocs);
}

Worker new_worker(const std::string& id, const std::string& stage, const WorkerResources& allocation) {
    return Worker(id, stage, allocation);
}

// Rust `.map(rds::WorkerGroup::from_worker).collect()`.
std::vector<WorkerGroup> to_groups(const std::vector<Worker>& workers) {
    std::vector<WorkerGroup> groups;
    for (const auto& worker : workers) {
        groups.push_back(WorkerGroup::from_worker(worker));
    }
    return groups;
}

// Rust `ClusterResources.nodes.get(id).unwrap()`.
const NodeResources& node_of(const WorkerAllocator& allocator, const std::string& id) {
    return allocator.cluster_resources.nodes.at(id);
}

void test_init() {
    WorkerAllocator allocator = make_allocator();
    check_size(allocator.num_nodes(), 2, "num_nodes");
}

void test_add_worker() {
    WorkerAllocator allocator = make_allocator();
    Worker worker = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    WorkerGroup worker_group = WorkerGroup::from_worker(worker);
    allocator.add_worker(worker_group);
    const WorkerGroup& fetched = allocator.get_worker("w1");
    check(fetched.id == "w1", "fetched id");
    std::map<std::string, std::size_t> map = allocator.get_num_workers_per_stage();
    auto stage1 = map.find("stage1");
    check_size(stage1 == map.end() ? 0 : stage1->second, 1, "stage1 count");
}

void test_add_workers() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})),
        new_worker("w2", "stage2", wr("1", 1.0f, {})),
    });
    allocator.add_workers(worker_groups);
    allocator.get_worker("w1");
    allocator.get_worker("w2");
}

void test_delete_workers() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})),
        new_worker("w2", "stage2", wr("1", 1.0f, {})),
    });
    allocator.add_workers(worker_groups);
    allocator.delete_workers({"w1"});
    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get w1").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should be gone");
    allocator.get_worker("w2");
}

void test_delete_non_existent_worker() {
    WorkerAllocator allocator = make_allocator();
    WorkerAllocatorError err =
        expect_allocator_error([&] { allocator.delete_workers({"non_existent"}); }, "delete non_existent");
    check(err.kind() == WorkerAllocatorError::Kind::WorkerNotFound, "variant WorkerNotFound");
    check(err.worker_id() == "non_existent", "WorkerNotFound id");
}

void test_make_detailed_utilization_table() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})),
        new_worker("w2", "stage2", wr("1", 1.0f, {})),
    });
    allocator.add_workers(worker_groups);
    const std::string table = allocator.make_detailed_utilization_table();
    check(contains(table, "Node 0"), "table contains Node 0");
    check(contains(table, "Node 1"), "table contains Node 1");
}

void test_overallocation() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup worker_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 10.0f, {})));
    WorkerAllocatorError err = expect_allocator_error([&] { allocator.add_worker(worker_group); }, "add 10 cpus");
    check(is_not_enough_resources(err), "expected Allocation(NotEnoughResources)");
}

void test_overallocation_single_gpu() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        new_worker("w1", "stage1", wr("0", 1.0f, {{0, 0.5f}})),
        new_worker("w2", "stage1", wr("0", 1.0f, {{0, 0.7f}})),
    });
    WorkerAllocatorError err =
        expect_allocator_error([&] { allocator.add_workers(worker_groups); }, "add_workers 0.5+0.7");
    check(is_not_enough_resources(err), "expected Allocation(NotEnoughResources)");
}

void test_overallocation_single_gpu_separate_calls() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup w1_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 1.0f, {{0, 0.5f}})));
    WorkerGroup w2_group = WorkerGroup::from_worker(new_worker("w2", "stage1", wr("0", 1.0f, {{0, 0.7f}})));
    allocator.add_worker(w1_group);
    WorkerAllocatorError err = expect_allocator_error([&] { allocator.add_worker(w2_group); }, "add second");
    check(is_not_enough_resources(err), "expected Allocation(NotEnoughResources)");
}

void test_adding_workers_with_existing_ids_raises() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        Worker("1", "1", WorkerResources("0", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(1.0))})),
        Worker("2", "1", WorkerResources("1", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(0.7))})),
        Worker("2", "1", WorkerResources("1", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(0.31))})),
    });
    WorkerAllocatorError err =
        expect_allocator_error([&] { allocator.add_workers(worker_groups); }, "duplicate batch");
    check(err.kind() == WorkerAllocatorError::Kind::DuplicateWorkerId, "variant DuplicateWorkerId");
    check(err.worker_id() == "2", "DuplicateWorkerId id");
}

void test_overallocation_with_fractional_resources() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        Worker("1", "1", WorkerResources("0", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(1.0))})),
        Worker("2", "1", WorkerResources("1", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(0.7))})),
        Worker("3", "1", WorkerResources("1", FixedUtil::zero(), {GpuAllocation(0, FixedUtil::from_num(0.31))})),
    });
    WorkerAllocatorError err =
        expect_allocator_error([&] { allocator.add_workers(worker_groups); }, "0.7 + 0.31 on one GPU");
    check(is_not_enough_resources(err), "expected Allocation(NotEnoughResources)");
}

void test_gpu_allocation_limit() {
    WorkerAllocator allocator = make_allocator();
    Worker worker("w1", "stage1",
                  WorkerResources("0", FixedUtil::from_num(1.0), {GpuAllocation(0, FixedUtil::from_num(1.5))}));
    WorkerGroup worker_group = WorkerGroup::from_worker(worker);
    WorkerAllocatorError err = expect_allocator_error([&] { allocator.add_worker(worker_group); }, "1.5 GPU");
    check(is_not_enough_resources(err), "expected Allocation(NotEnoughResources)");
}

void test_get_worker() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup worker_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})));
    allocator.add_worker(worker_group);
    const WorkerGroup& retrieved = allocator.get_worker("w1");
    check(retrieved.id == "w1", "retrieved id");
    check(retrieved.stage_name == "stage1", "retrieved stage");
}

void test_get_nonexistent_worker() {
    WorkerAllocator allocator = make_allocator();
    WorkerAllocatorError err = expect_allocator_error([&] { allocator.get_worker("nonexistent"); }, "get");
    check(err.kind() == WorkerAllocatorError::Kind::WorkerNotFound, "variant WorkerNotFound");
    check(err.worker_id() == "nonexistent", "WorkerNotFound id");
}

void test_delete_worker() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup worker_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})));
    allocator.add_worker(worker_group);
    allocator.remove_worker("w1");
    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get after remove").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should be gone");
}

void test_calculate_node_cpu_utilizations() {
    WorkerAllocator allocator = make_allocator();
    std::vector<WorkerGroup> worker_groups = to_groups({
        new_worker("w1", "stage1", wr("0", 4.0f, {})),
        new_worker("w2", "stage2", wr("1", 2.0f, {})),
    });
    allocator.add_workers(worker_groups);
    std::map<std::string, float> utils = allocator.calculate_node_cpu_utilizations();
    check_size(utils.size(), 2, "utils size");
    const float u0 = utils.count("0") ? utils.at("0") : 0.0f;
    const float u1 = utils.count("1") ? utils.at("1") : 0.0f;
    check_near(u0, 0.5f, 1e-6f, "node 0 utilization");
    check_near(u1, 0.5f, 1e-6f, "node 1 utilization");
}

// ============================================================================
// WorkerGroup-specific Tests
// ============================================================================

void test_workergroup_creation_from_worker() {
    Worker worker = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    WorkerGroup worker_group = WorkerGroup::from_worker(worker);

    check(worker_group.id == "w1", "id");
    check(worker_group.stage_name == "stage1", "stage_name");
    check_size(worker_group.allocations.size(), 1, "allocations.len()");
    check(worker_group.allocations[0].node == worker.allocation.node, "allocations[0].node");
    check(worker_group.allocations[0].cpus == worker.allocation.cpus, "allocations[0].cpus");
    check(worker_group.allocations[0].gpus == worker.allocation.gpus, "allocations[0].gpus");
}

void test_workergroup_with_multiple_allocations() {
    WorkerResources allocation1 = wr("0", 2.0f, {{0, 0.5f}});
    WorkerResources allocation2 = wr("1", 1.0f, {{0, 0.25f}});

    WorkerGroup worker_group;
    worker_group.id = "multi_node_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {allocation1, allocation2};

    check(worker_group.id == "multi_node_worker", "id");
    check(worker_group.stage_name == "stage1", "stage_name");
    check_size(worker_group.allocations.size(), 2, "allocations.len()");
    check(worker_group.allocations[0].node == "0", "allocations[0].node");
    check(worker_group.allocations[1].node == "1", "allocations[1].node");
}

void test_workergroup_allocator_add_single() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup worker_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})));

    // Initial state: no resources allocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "initial used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "initial gpu0");

    allocator.add_worker(worker_group);

    const WorkerGroup& retrieved = allocator.get_worker("w1");
    check(retrieved.id == "w1", "id");
    check(retrieved.stage_name == "stage1", "stage_name");
    check_size(retrieved.allocations.size(), 1, "allocations.len()");

    // Resources were actually allocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "used_cpus after add");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "gpu0 after add");
}

void test_workergroup_allocator_add_multiple_allocations() {
    WorkerAllocator allocator = make_allocator();
    WorkerResources allocation1 = wr("0", 2.0f, {{0, 0.5f}});
    WorkerResources allocation2 = wr("1", 1.0f, {{0, 0.25f}});

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "initial node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "initial node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "initial node1 used_cpus");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.0f, "initial node1 gpu0");

    WorkerGroup worker_group;
    worker_group.id = "multi_node_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {allocation1, allocation2};

    allocator.add_worker(worker_group);

    const WorkerGroup& retrieved = allocator.get_worker("multi_node_worker");
    check(retrieved.id == "multi_node_worker", "id");
    check_size(retrieved.allocations.size(), 2, "allocations.len()");
    check(retrieved.allocations[0].node == "0", "allocations[0].node");
    check(retrieved.allocations[1].node == "1", "allocations[1].node");

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.25f, "node1 gpu0");
}

void test_workergroup_allocator_remove() {
    WorkerAllocator allocator = make_allocator();
    WorkerGroup worker_group = WorkerGroup::from_worker(new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}})));

    allocator.add_worker(worker_group);
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "used_cpus after add");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "gpu0 after add");

    WorkerGroup removed = allocator.remove_worker("w1");
    check(removed.id == "w1", "removed id");
    check_size(removed.allocations.size(), 1, "removed allocations.len()");

    // Removed from the allocator.
    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get after remove").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should be gone");

    // Resources were deallocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "used_cpus after remove");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "gpu0 after remove");
}

void test_workergroup_allocator_remove_multi_allocation() {
    WorkerAllocator allocator = make_allocator();
    WorkerResources allocation1 = wr("0", 2.0f, {{0, 0.5f}});
    WorkerResources allocation2 = wr("1", 1.0f, {{0, 0.25f}});

    WorkerGroup worker_group;
    worker_group.id = "multi_node_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {allocation1, allocation2};

    allocator.add_worker(worker_group);

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus after add");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0 after add");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus after add");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.25f, "node1 gpu0 after add");

    WorkerGroup removed = allocator.remove_worker("multi_node_worker");
    check(removed.id == "multi_node_worker", "removed id");
    check_size(removed.allocations.size(), 2, "removed allocations.len()");

    check(expect_allocator_error([&] { allocator.get_worker("multi_node_worker"); }, "get after remove").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "multi_node_worker should be gone");

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "node0 used_cpus after remove");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "node0 gpu0 after remove");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "node1 used_cpus after remove");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.0f, "node1 gpu0 after remove");
}

void test_workergroup_allocator_add_multiple_worker_groups() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage2", wr("1", 1.0f, {}));

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "initial node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "initial node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "initial node1 used_cpus");

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});
    allocator.add_workers(worker_groups);

    allocator.get_worker("w1");
    allocator.get_worker("w2");

    std::vector<WorkerGroup> all_workers = allocator.get_workers();
    check_size(all_workers.size(), 2, "get_workers().len()");

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus");
}

void test_workergroup_allocator_delete_multiple() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage2", wr("1", 1.0f, {}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    allocator.add_workers(worker_groups);

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus after add");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0 after add");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus after add");

    allocator.delete_workers({"w1"});

    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get w1").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should be gone");
    allocator.get_worker("w2");

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "node0 used_cpus after delete");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "node0 gpu0 after delete");
    // w2's resources remain.
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus after delete");
}

void test_workergroup_cross_node_allocation() {
    WorkerAllocator allocator = make_allocator();

    // A worker group that spans two nodes.
    WorkerResources allocation1 = wr("0", 2.0f, {{0, 0.5f}});
    WorkerResources allocation2 = wr("1", 1.0f, {{0, 0.25f}});

    WorkerGroup worker_group;
    worker_group.id = "cross_node_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {allocation1, allocation2};

    allocator.add_worker(worker_group);

    const WorkerGroup& retrieved = allocator.get_worker("cross_node_worker");
    check_size(retrieved.allocations.size(), 2, "allocations.len()");

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.25f, "node1 gpu0");
}

void test_workergroup_cross_node_allocation_rollback() {
    WorkerAllocator allocator = make_allocator();

    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "initial node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "initial node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "initial node1 used_cpus");

    // The second allocation fails: node1 has only 4 CPUs.
    WorkerResources allocation1 = wr("0", 2.0f, {{0, 0.5f}});
    WorkerResources allocation2 = wr("1", 10.0f, {});

    WorkerGroup worker_group;
    worker_group.id = "cross_node_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {allocation1, allocation2};

    bool failed = false;
    try {
        allocator.add_worker(worker_group);
    } catch (const WorkerAllocatorError&) {
        failed = true;
    }
    check(failed, "add_worker should fail");

    // Rollback: no resources stay allocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "node0 used_cpus after rollback");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "node0 gpu0 after rollback");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "node1 used_cpus after rollback");

    // The worker group was not added.
    check(expect_allocator_error([&] { allocator.get_worker("cross_node_worker"); }, "get").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "cross_node_worker should not be added");
}

void test_workergroup_empty_allocations() {
    WorkerGroup worker_group;
    worker_group.id = "empty_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {};

    check(worker_group.id == "empty_worker", "id");
    check_size(worker_group.allocations.size(), 0, "allocations.len()");
}

void test_workergroup_allocator_with_empty_allocations() {
    WorkerAllocator allocator = make_allocator();

    WorkerGroup worker_group;
    worker_group.id = "empty_worker";
    worker_group.stage_name = "stage1";
    worker_group.allocations = {};

    // Succeeds: empty allocations need no resources.
    allocator.add_worker(worker_group);

    const WorkerGroup& retrieved = allocator.get_worker("empty_worker");
    check_size(retrieved.allocations.size(), 0, "allocations.len()");
}

void test_workergroup_duplicate_id_detection() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w1", "stage2", wr("1", 1.0f, {})); // same ID

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    WorkerAllocatorError err = expect_allocator_error([&] { allocator.add_workers(worker_groups); }, "duplicate");
    check(err.kind() == WorkerAllocatorError::Kind::DuplicateWorkerId, "variant DuplicateWorkerId");
    check(err.worker_id() == "w1", "DuplicateWorkerId id");
}

void test_workergroup_get_workers() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage2", wr("1", 1.0f, {}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    allocator.add_workers(worker_groups);

    std::vector<WorkerGroup> all_workers = allocator.get_workers();
    check_size(all_workers.size(), 2, "get_workers().len()");

    // Rust checks membership; the C++ result is ordered by stage name, then worker id.
    bool has_w1 = false;
    bool has_w2 = false;
    for (const auto& worker : all_workers) {
        has_w1 = has_w1 || worker.id == "w1";
        has_w2 = has_w2 || worker.id == "w2";
    }
    check(has_w1, "contains w1");
    check(has_w2, "contains w2");
}

void test_workergroup_get_num_workers_per_stage() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage1", wr("0", 1.0f, {}));
    Worker worker3 = new_worker("w3", "stage2", wr("1", 1.0f, {}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2, worker3});

    allocator.add_workers(worker_groups);

    std::map<std::string, std::size_t> counts = allocator.get_num_workers_per_stage();
    check_size(counts.count("stage1") ? counts.at("stage1") : 0, 2, "stage1 count");
    check_size(counts.count("stage2") ? counts.at("stage2") : 0, 1, "stage2 count");
}

void test_workergroup_initialization_with_workers() {
    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage2", wr("1", 1.0f, {}));

    std::vector<WorkerGroup> initial_workers = to_groups({worker1, worker2});

    WorkerAllocator allocator(make_simple_cluster(), initial_workers);

    allocator.get_worker("w1");
    allocator.get_worker("w2");

    std::map<std::string, std::size_t> counts = allocator.get_num_workers_per_stage();
    check_size(counts.count("stage1") ? counts.at("stage1") : 0, 1, "stage1 count");
    check_size(counts.count("stage2") ? counts.at("stage2") : 0, 1, "stage2 count");

    // Resources were allocated during initialization.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 2.0f, "node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, "node0 gpu0");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus");
}

void test_workergroup_initialization_with_duplicate_workers() {
    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w1", "stage2", wr("1", 1.0f, {})); // same ID

    std::vector<WorkerGroup> initial_workers = to_groups({worker1, worker2});

    WorkerAllocatorError err = expect_allocator_error(
        [&] { WorkerAllocator allocator(make_simple_cluster(), initial_workers); }, "constructor with duplicates");
    check(err.kind() == WorkerAllocatorError::Kind::DuplicateWorkerId, "variant DuplicateWorkerId");
    check(err.worker_id() == "w1", "DuplicateWorkerId id");
}

void test_workergroup_complex_multi_node_scenario() {
    WorkerAllocator allocator = make_allocator();

    // Several worker groups across different nodes.
    Worker worker1 = new_worker("w1", "stage1", wr("0", 1.0f, {{0, 0.3f}}));
    Worker worker2 = new_worker("w2", "stage1", wr("0", 1.0f, {{1, 0.4f}}));

    // A multi-allocation worker group spanning both nodes.
    WorkerResources allocation1 = wr("0", 1.0f, {{0, 0.2f}});
    WorkerResources allocation2 = wr("1", 1.0f, {{0, 0.3f}});
    WorkerGroup multi_node_worker;
    multi_node_worker.id = "multi_node";
    multi_node_worker.stage_name = "stage2";
    multi_node_worker.allocations = {allocation1, allocation2};

    // Initial state.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "initial node0 used_cpus");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "initial node0 gpu0");
    check_f32(node_of(allocator, "0").gpus[1].used_fraction.to_f32(), 0.0f, "initial node0 gpu1");
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 0.0f, "initial node1 used_cpus");
    check_f32(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.0f, "initial node1 gpu0");

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});
    worker_groups.push_back(multi_node_worker);

    allocator.add_workers(worker_groups);

    allocator.get_worker("w1");
    allocator.get_worker("w2");
    allocator.get_worker("multi_node");

    // Node 0: w1 (1.0 CPU, 0.3 GPU0) + w2 (1.0 CPU, 0.4 GPU1) + multi_node (1.0 CPU, 0.2 GPU0).
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 3.0f, "node0 used_cpus");
    check_near(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.5f, 1e-4f, "node0 gpu0");
    check_near(node_of(allocator, "0").gpus[1].used_fraction.to_f32(), 0.4f, 1e-4f, "node0 gpu1");

    // Node 1: multi_node (1.0 CPU, 0.3 GPU0).
    check_f32(node_of(allocator, "1").used_cpus.to_f32(), 1.0f, "node1 used_cpus");
    check_near(node_of(allocator, "1").gpus[0].used_fraction.to_f32(), 0.3f, 1e-4f, "node1 gpu0");

    std::map<std::string, std::size_t> counts = allocator.get_num_workers_per_stage();
    check_size(counts.count("stage1") ? counts.at("stage1") : 0, 2, "stage1 count");
    check_size(counts.count("stage2") ? counts.at("stage2") : 0, 1, "stage2 count");
}

void test_workergroup_gpu_overallocation_detection() {
    WorkerAllocator allocator = make_allocator();

    // The first worker takes 0.8 of GPU 0.
    Worker worker1 = new_worker("w1", "stage1", wr("0", 1.0f, {{0, 0.8f}}));
    // The second takes 0.5 of the same GPU (total 1.3 > 1.0).
    Worker worker2 = new_worker("w2", "stage1", wr("0", 1.0f, {{0, 0.5f}}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    bool failed = false;
    try {
        allocator.add_workers(worker_groups);
    } catch (const WorkerAllocatorError&) {
        failed = true;
    }
    check(failed, "add_workers should fail");

    // Rollback: no resources stay allocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "node0 used_cpus after rollback");
    check_f32(node_of(allocator, "0").gpus[0].used_fraction.to_f32(), 0.0f, "node0 gpu0 after rollback");

    // No workers were added.
    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get w1").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should not be added");
    check(expect_allocator_error([&] { allocator.get_worker("w2"); }, "get w2").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w2 should not be added");
}

void test_workergroup_cpu_overallocation_detection() {
    WorkerAllocator allocator = make_allocator();

    // The first worker takes 6.0 CPUs (node 0 has 8.0 in total).
    Worker worker1 = new_worker("w1", "stage1", wr("0", 6.0f, {}));
    // The second takes 3.0 CPUs (total 9.0 > 8.0).
    Worker worker2 = new_worker("w2", "stage1", wr("0", 3.0f, {}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    bool failed = false;
    try {
        allocator.add_workers(worker_groups);
    } catch (const WorkerAllocatorError&) {
        failed = true;
    }
    check(failed, "add_workers should fail");

    // Rollback: no resources stay allocated.
    check_f32(node_of(allocator, "0").used_cpus.to_f32(), 0.0f, "node0 used_cpus after rollback");

    // No workers were added.
    check(expect_allocator_error([&] { allocator.get_worker("w1"); }, "get w1").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w1 should not be added");
    check(expect_allocator_error([&] { allocator.get_worker("w2"); }, "get w2").kind() ==
              WorkerAllocatorError::Kind::WorkerNotFound,
          "w2 should not be added");
}

void test_workergroup_utilization_table_with_workergroups() {
    WorkerAllocator allocator = make_allocator();

    Worker worker1 = new_worker("w1", "stage1", wr("0", 2.0f, {{0, 0.5f}}));
    Worker worker2 = new_worker("w2", "stage2", wr("1", 1.0f, {}));

    std::vector<WorkerGroup> worker_groups = to_groups({worker1, worker2});

    allocator.add_workers(worker_groups);

    const std::string table = allocator.make_detailed_utilization_table();
    check(contains(table, "Node 0"), "table contains Node 0");
    check(contains(table, "Node 1"), "table contains Node 1");

    // The table shows the utilization: CPU usage 2.00 and GPU usage 0.50.
    check(contains(table, "2.00"), "table contains CPU usage 2.00");
    check(contains(table, "0.50"), "table contains GPU usage 0.50");
}

struct TestCase {
    const char* name;
    void (*run)();
};

}  // namespace

int main() {
    const TestCase tests[] = {
        {"test_init", test_init},
        {"test_add_worker", test_add_worker},
        {"test_add_workers", test_add_workers},
        {"test_delete_workers", test_delete_workers},
        {"test_delete_non_existent_worker", test_delete_non_existent_worker},
        {"test_make_detailed_utilization_table", test_make_detailed_utilization_table},
        {"test_overallocation", test_overallocation},
        {"test_overallocation_single_gpu", test_overallocation_single_gpu},
        {"test_overallocation_single_gpu_separate_calls", test_overallocation_single_gpu_separate_calls},
        {"test_adding_workers_with_existing_ids_raises", test_adding_workers_with_existing_ids_raises},
        {"test_overallocation_with_fractional_resources", test_overallocation_with_fractional_resources},
        {"test_gpu_allocation_limit", test_gpu_allocation_limit},
        {"test_get_worker", test_get_worker},
        {"test_get_nonexistent_worker", test_get_nonexistent_worker},
        {"test_delete_worker", test_delete_worker},
        {"test_calculate_node_cpu_utilizations", test_calculate_node_cpu_utilizations},
        {"test_workergroup_creation_from_worker", test_workergroup_creation_from_worker},
        {"test_workergroup_with_multiple_allocations", test_workergroup_with_multiple_allocations},
        {"test_workergroup_allocator_add_single", test_workergroup_allocator_add_single},
        {"test_workergroup_allocator_add_multiple_allocations", test_workergroup_allocator_add_multiple_allocations},
        {"test_workergroup_allocator_remove", test_workergroup_allocator_remove},
        {"test_workergroup_allocator_remove_multi_allocation", test_workergroup_allocator_remove_multi_allocation},
        {"test_workergroup_allocator_add_multiple_worker_groups",
         test_workergroup_allocator_add_multiple_worker_groups},
        {"test_workergroup_allocator_delete_multiple", test_workergroup_allocator_delete_multiple},
        {"test_workergroup_cross_node_allocation", test_workergroup_cross_node_allocation},
        {"test_workergroup_cross_node_allocation_rollback", test_workergroup_cross_node_allocation_rollback},
        {"test_workergroup_empty_allocations", test_workergroup_empty_allocations},
        {"test_workergroup_allocator_with_empty_allocations", test_workergroup_allocator_with_empty_allocations},
        {"test_workergroup_duplicate_id_detection", test_workergroup_duplicate_id_detection},
        {"test_workergroup_get_workers", test_workergroup_get_workers},
        {"test_workergroup_get_num_workers_per_stage", test_workergroup_get_num_workers_per_stage},
        {"test_workergroup_initialization_with_workers", test_workergroup_initialization_with_workers},
        {"test_workergroup_initialization_with_duplicate_workers",
         test_workergroup_initialization_with_duplicate_workers},
        {"test_workergroup_complex_multi_node_scenario", test_workergroup_complex_multi_node_scenario},
        {"test_workergroup_gpu_overallocation_detection", test_workergroup_gpu_overallocation_detection},
        {"test_workergroup_cpu_overallocation_detection", test_workergroup_cpu_overallocation_detection},
        {"test_workergroup_utilization_table_with_workergroups", test_workergroup_utilization_table_with_workergroups},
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
    std::cout << (total - failures) << "/" << total << " allocator tests passed\n";
    return failures == 0 ? 0 : 1;
}
