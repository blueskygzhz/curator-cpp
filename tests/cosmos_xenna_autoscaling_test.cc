// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/autoscaling_algorithms.rs (its #[cfg(test)] module).
// One check function per Rust #[test], same name, same expected values as the Rust asserts.
//
// Differences from the Rust tests:
//   * Rust init()/env_logger is not used by these tests, so there is nothing to port for it.
//   * println! output of test_mixed_pipeline_throughput_balancing and test_mixed_pipeline_with_manual_requests_and_scaling
//     (manual inspection only) is not reproduced.
//   * test_large_number_of_nodes is behind the release-tests feature in Rust, and its v0.2.0 body does not compile
//     (WorkerShapeWrapper, a 6-argument make_cluster, FractionalGpu::num_gpus/num_nvdecs/num_nvencs and
//     ProblemStageState::workers no longer exist). Here it is adapted to the current API with the same intent:
//     100 nodes of 24 CPUs and 8 GPUs; stage 0 CPU-only, stages 1..=14 fractional GPU (0.1, 1 CPU; the nvdec/nvenc
//     counts have no counterpart in the current API and are dropped), stage 15 CPU-only; a second run on the
//     resulting state must add and delete nothing. It always runs in this file.
//   * Rust panics are checked with std::exception, since the C++ port throws std::logic_error where Rust panics.

#include "curator/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.h"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using curator::cosmos_xenna::scheduling::calculate_num_slots_per_worker_for_all_stages;
using curator::cosmos_xenna::scheduling::ClusterResources;
using curator::cosmos_xenna::scheduling::CpuOnly;
using curator::cosmos_xenna::scheduling::Estimate;
using curator::cosmos_xenna::scheduling::Estimates;
using curator::cosmos_xenna::scheduling::FixedUtil;
using curator::cosmos_xenna::scheduling::FractionalGpu;
using curator::cosmos_xenna::scheduling::GpuAllocation;
using curator::cosmos_xenna::scheduling::GpuResources;
using curator::cosmos_xenna::scheduling::Measurements;
using curator::cosmos_xenna::scheduling::NodeResources;
using curator::cosmos_xenna::scheduling::OptionalDouble;
using curator::cosmos_xenna::scheduling::Problem;
using curator::cosmos_xenna::scheduling::ProblemStage;
using curator::cosmos_xenna::scheduling::ProblemStageState;
using curator::cosmos_xenna::scheduling::ProblemState;
using curator::cosmos_xenna::scheduling::ProblemWorkerGroupState;
using curator::cosmos_xenna::scheduling::run_fragmentation_autoscaler;
using curator::cosmos_xenna::scheduling::SpeedAndNumberOfReturnsEstimator;
using curator::cosmos_xenna::scheduling::SpmdNodeMultiple;
using curator::cosmos_xenna::scheduling::SpmdSmallerThanNodeResources;
using curator::cosmos_xenna::scheduling::Solution;
using curator::cosmos_xenna::scheduling::StageMeasurements;
using curator::cosmos_xenna::scheduling::TaskMeasurement;
using curator::cosmos_xenna::scheduling::Uuid;
using curator::cosmos_xenna::scheduling::WholeNumberedGpu;
using curator::cosmos_xenna::scheduling::WorkerIdFactory;
using curator::cosmos_xenna::scheduling::WorkerResources;
using curator::cosmos_xenna::scheduling::WorkerShape;

// assert!/assert_eq! equivalents: a failed check throws, the runner records it and moves on.
void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

std::string vec_to_string(const std::vector<std::size_t>& values) {
    std::string out = "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i > 0) {
            out += ", ";
        }
        out += std::to_string(values[i]);
    }
    return out + "]";
}

// Rust assert_eq! on Vec<usize>.
void assert_vec_eq(const std::vector<std::size_t>& actual, const std::vector<std::size_t>& expected,
                   const std::string& label) {
    check(actual == expected, label + ": expected " + vec_to_string(expected) + ", got " + vec_to_string(actual));
}

// Rust assert_eq! on usize.
void assert_size_eq(std::size_t actual, std::size_t expected, const std::string& label) {
    check(actual == expected,
          label + ": expected " + std::to_string(expected) + ", got " + std::to_string(actual));
}

// Rust (a - b).abs() < tolerance.
void assert_near(double actual, double expected, double tolerance, const std::string& label) {
    check(std::fabs(actual - expected) < tolerance,
          label + ": expected " + std::to_string(expected) + ", got " + std::to_string(actual));
}

// Rust assert!(actual >= minimum).
void assert_at_least(std::size_t actual, std::size_t minimum, const std::string& message) {
    check(actual >= minimum, message + " (got " + std::to_string(actual) + ", minimum " + std::to_string(minimum) + ")");
}

// Rust assert!(actual > minimum).
void assert_greater_than(std::size_t actual, std::size_t minimum, const std::string& message) {
    check(actual > minimum, message + " (got " + std::to_string(actual) + ", minimum exclusive " +
                                std::to_string(minimum) + ")");
}

// Rust assert_eq!(x.num_new_workers_per_stage()[index], value) style checks use the vectors directly; these
// helpers just make the index lookups explicit.
std::size_t at_index(const std::vector<std::size_t>& values, std::size_t index) {
    return values.at(index);
}

// Rust make_cluster in the tests: num_nodes nodes named "node{i}" with cpus_per_node CPUs and gpus_per_node
// GPUs. When heterogeneous, even-numbered nodes have half the CPUs and half the GPUs (integer division).
ClusterResources make_cluster(std::size_t num_nodes, std::size_t cpus_per_node, std::size_t gpus_per_node,
                              bool heterogeneous) {
    std::map<std::string, NodeResources> nodes;
    for (std::size_t i = 0; i < num_nodes; ++i) {
        float cpus = static_cast<float>(cpus_per_node);
        std::size_t gpus = gpus_per_node;
        if (heterogeneous && (i % 2 == 0)) {
            cpus = static_cast<float>(cpus_per_node) / 2.0f;
            gpus = gpus_per_node / 2;
        }

        std::vector<GpuResources> gpu_vec;
        for (std::size_t g = 0; g < gpus; ++g) {
            gpu_vec.push_back(GpuResources(static_cast<std::uint8_t>(i), Uuid::new_v4(), FixedUtil::zero()));
        }
        const std::string name = "node" + std::to_string(i);
        nodes[name] = NodeResources(FixedUtil::zero(), FixedUtil::from_num(cpus), gpu_vec, name);
    }
    return ClusterResources(nodes);
}

// Rust make_default_state_for_stages: no workers, 2 slots per worker, not finished.
ProblemState make_default_state_for_stages(const Problem& problem) {
    std::vector<ProblemStageState> stages;
    for (const ProblemStage& s : problem.stages) {
        stages.push_back(ProblemStageState(s.name, std::vector<ProblemWorkerGroupState>(), 2, false));
    }
    return ProblemState(stages);
}

// Rust estimates_from_speeds: speed as given, returns per batch 1.0.
Estimates estimates_from_speeds(const std::vector<OptionalDouble>& speeds) {
    Estimates out;
    for (const OptionalDouble& s : speeds) {
        out.stages.push_back(Estimate(s, OptionalDouble::some(1.0)));
    }
    return out;
}

OptionalDouble some(double value) { return OptionalDouble::some(value); }
OptionalDouble none() { return OptionalDouble::none(); }

// Rust CpuOnly { num_cpus: ... } as a WorkerShape.
WorkerShape cpu_only(FixedUtil num_cpus) { return WorkerShape::make_cpu_only(CpuOnly(num_cpus)); }

// Rust WholeNumberedGpu { num_gpus, num_cpus } as a WorkerShape.
WorkerShape whole_gpu(std::uint8_t num_gpus, FixedUtil num_cpus) {
    return WorkerShape::make_whole_numbered_gpu(WholeNumberedGpu(num_gpus, num_cpus));
}

// Rust FractionalGpu { gpu_fraction, num_cpus } as a WorkerShape.
WorkerShape fractional_gpu(FixedUtil gpu_fraction, FixedUtil num_cpus) {
    return WorkerShape::make_fractional_gpu(FractionalGpu(gpu_fraction, num_cpus));
}

// Rust ProblemStage { ..., requested_num_workers: Some(n), ... }.
ProblemStage with_requested(ProblemStage stage, std::size_t requested) {
    stage.has_requested_num_workers = true;
    stage.requested_num_workers = requested;
    return stage;
}

// Rust ProblemStage { ..., over_provision_factor: Some(f), ... }.
ProblemStage with_over_provision(ProblemStage stage, float factor) {
    stage.has_over_provision_factor = true;
    stage.over_provision_factor = factor;
    return stage;
}

// Rust Estimate { batches_per_second_per_worker: Some(speed), num_returns_per_batch: Some(returns) }.
Estimate estimate(double speed, double returns) { return Estimate(some(speed), some(returns)); }

// Rust GpuAllocation { offset, used_fraction }.
GpuAllocation gpu_alloc(std::size_t offset, FixedUtil used_fraction) { return GpuAllocation(offset, used_fraction); }

// --------------------
// Estimators
// --------------------

void test_speed_estimator_basic() {
    const std::size_t num_stages = 3;
    SpeedAndNumberOfReturnsEstimator estimator(num_stages, 10.0, 1);
    const double current_time = 100.0;
    const Measurements measurements(
        current_time,
        {
            StageMeasurements({TaskMeasurement(99.0, 100.0, 1)}),
            StageMeasurements({TaskMeasurement(98.0, 100.0, 1)}),
            StageMeasurements(std::vector<TaskMeasurement>()),
        });
    estimator.update_with_measurements(measurements);
    const Estimates estimates = estimator.get_estimates(current_time);
    check(estimates.stages.size() == 3, "test_speed_estimator_basic: expected 3 stages");
    const OptionalDouble speed0 = estimates.stages[0].batches_per_second_per_worker;
    const OptionalDouble speed1 = estimates.stages[1].batches_per_second_per_worker;
    const OptionalDouble speed2 = estimates.stages[2].batches_per_second_per_worker;
    check(speed0.has_value, "test_speed_estimator_basic: stage 0 speed is None");
    check(speed1.has_value, "test_speed_estimator_basic: stage 1 speed is None");
    assert_near(speed0.value, 1.0, 1e-3, "test_speed_estimator_basic: speed 0");
    assert_near(speed1.value, 0.5, 1e-3, "test_speed_estimator_basic: speed 1");
    check(!speed2.has_value, "test_speed_estimator_basic: stage 2 speed should be None");
}

void test_speed_estimator_window() {
    SpeedAndNumberOfReturnsEstimator estimator(1, 10.0, 2);
    const Measurements measurements(0.0, {StageMeasurements({TaskMeasurement(0.0, 1.0, 1)})});
    estimator.update_with_measurements(measurements);
    const Estimates estimates = estimator.get_estimates(5.0);
    check(estimates.stages[0].batches_per_second_per_worker.has_value,
          "test_speed_estimator_window: speed at t=5 should be set");
    assert_near(estimates.stages[0].batches_per_second_per_worker.value, 1.0, 1e-3,
                "test_speed_estimator_window: speed at t=5");

    const Estimates estimates2 = estimator.get_estimates(15.0);
    check(estimates2.stages[0].batches_per_second_per_worker.has_value,
          "test_speed_estimator_window: speed at t=15 should be set");
}

// --------------------
// Slots
// --------------------

void test_calculate_slots_no_speeds() {
    const std::vector<std::size_t> num_workers = {2, 3, 1};
    const std::vector<std::size_t> current_slots = {4, 5, 6};
    const std::vector<OptionalDouble> last_valid_speeds = {none(), some(1.0), none()};
    const std::vector<std::size_t> slots =
        calculate_num_slots_per_worker_for_all_stages(num_workers, current_slots, last_valid_speeds, 1.0, 2);
    assert_vec_eq(slots, current_slots, "test_calculate_slots_no_speeds");
}

void test_calculate_slots_with_speeds() {
    const std::vector<std::size_t> num_workers = {1, 1, 1};
    const std::vector<std::size_t> current_slots = {1, 1, 1};
    const std::vector<OptionalDouble> last_valid_speeds = {some(1.0), some(2.0), some(0.5)};
    const std::vector<std::size_t> slots =
        calculate_num_slots_per_worker_for_all_stages(num_workers, current_slots, last_valid_speeds, 0.1, 2);
    assert_vec_eq(slots, {10, 10, 10}, "test_calculate_slots_with_speeds: slots at 0.1 Hz");

    const std::vector<std::size_t> slots_fast =
        calculate_num_slots_per_worker_for_all_stages(num_workers, current_slots, last_valid_speeds, 10.0, 2);
    assert_vec_eq(slots_fast, {2, 2, 2}, "test_calculate_slots_with_speeds: slots at 10 Hz");
}

void test_calculate_slots_respects_minimum() {
    const std::vector<std::size_t> num_workers = {1, 1, 1};
    const std::vector<std::size_t> current_slots = {10, 20, 30};
    const std::vector<OptionalDouble> last_valid_speeds = {some(1.0), some(1.0), some(1.0)};
    const std::vector<std::size_t> slots =
        calculate_num_slots_per_worker_for_all_stages(num_workers, current_slots, last_valid_speeds, 1.0, 2);
    assert_vec_eq(slots, current_slots, "test_calculate_slots_respects_minimum");
}

// --------------------
// Autoscaling
// --------------------

void test_simple_autoscaling_cpu_only() {
    Problem problem(make_cluster(1, 4, 0, false),
                    {ProblemStage("stage_0", 1, cpu_only(FixedUtil::one()))});
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = Estimates{{estimate(1.0, 1.0)}};
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {4}, "test_simple_autoscaling_cpu_only: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0}, "test_simple_autoscaling_cpu_only: deleted workers");
}

void test_manual_worker_count_respected() {
    Problem problem(make_cluster(2, 24, 4, false),
                    {
                        with_requested(ProblemStage("stage_0", 1, cpu_only(FixedUtil::one())), 10),
                        ProblemStage("stage_1", 1, whole_gpu(1, FixedUtil::one())),
                        with_requested(ProblemStage("stage_2", 1, cpu_only(FixedUtil::one())), 5),
                    });
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0), some(0.5), some(10.0)});
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {10, 8, 5}, "test_manual_worker_count_respected: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0},
                  "test_manual_worker_count_respected: deleted workers");
}

void test_manual_worker_count_respected_single_stage() {
    Problem problem(make_cluster(1, 24, 0, false),
                    {with_requested(ProblemStage("stage_0", 1, cpu_only(FixedUtil::one())), 10)});
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0)});
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {10},
                  "test_manual_worker_count_respected_single_stage: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0},
                  "test_manual_worker_count_respected_single_stage: deleted workers");
}

void test_minimum_one_worker_per_stage() {
    // Mirror the original expectation: single node with 8 CPUs and three CPU-only stages.
    Problem problem(make_cluster(1, 8, 0, false),
                    {
                        ProblemStage("stage_0", 1, cpu_only(FixedUtil::one())),
                        ProblemStage("stage_1", 1, cpu_only(FixedUtil::one())),
                        ProblemStage("stage_2", 1, cpu_only(FixedUtil::one())),
                    });
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0), none(), some(0.5)});
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {2, 2, 4}, "test_minimum_one_worker_per_stage: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0},
                  "test_minimum_one_worker_per_stage: deleted workers");
}

void test_gpu_fragmentation_awareness() {
    Problem problem(make_cluster(1, 8, 2, false),
                    {
                        ProblemStage("stage_0", 1, fractional_gpu(FixedUtil::from_num(0.5), FixedUtil::one())),
                        ProblemStage("stage_1", 1, whole_gpu(1, FixedUtil::one())),
                        ProblemStage("stage_2", 1, cpu_only(FixedUtil::one())),
                    });
    std::vector<ProblemStageState> stage_states;
    for (const ProblemStage& s : problem.stages) {
        stage_states.push_back(ProblemStageState(s.name, std::vector<ProblemWorkerGroupState>(), 1, false));
    }
    const ProblemState state(stage_states);
    const Estimates estimates = estimates_from_speeds({some(1.0), some(1.0), some(1.0)});
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {2, 1, 1}, "test_gpu_fragmentation_awareness: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0},
                  "test_gpu_fragmentation_awareness: deleted workers");
}

void test_overallocation_target() {
    Problem problem(make_cluster(1, 1000, 8, false),
                    {
                        ProblemStage("stage_0", 1, cpu_only(FixedUtil::one())),
                        ProblemStage("stage_1", 1, whole_gpu(1, FixedUtil::one())),
                        ProblemStage("stage_2", 1, cpu_only(FixedUtil::one())),
                    });
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(0.1), some(1.0), some(0.05)});
    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);
    assert_vec_eq(sol.num_new_workers_per_stage(), {120, 8, 240}, "test_overallocation_target: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0}, "test_overallocation_target: deleted workers");
}

// --------------------
// SPMD shape tests
// --------------------

void test_spmd_node_multiple_basic_allocation() {
    // A cluster with 4 nodes, each with 8 CPUs and 2 GPUs.
    Problem problem(make_cluster(4, 8, 2, false),
                    {ProblemStage("spmd_stage", 1,
                                  WorkerShape::make_spmd_node_multiple(
                                      SpmdNodeMultiple(4, FixedUtil::from_num(2.0), 2)))});  // Needs 2 nodes.
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0)});
    WorkerIdFactory worker_id_factory;

    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    // The autoscaling algorithm should allocate at least 1 worker group.
    assert_at_least(sol.num_new_workers_per_stage()[0], 1, "test_spmd_node_multiple_basic_allocation: new groups");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0}, "test_spmd_node_multiple_basic_allocation: deleted");

    // Verify the worker groups have the correct number of allocations.
    const curator::cosmos_xenna::scheduling::StageSolution& stage_solution = sol.stages[0];
    assert_at_least(stage_solution.new_workers.size(), 1, "test_spmd_node_multiple_basic_allocation: groups");

    // Check the first worker group.
    const ProblemWorkerGroupState& worker_group = stage_solution.new_workers[0];
    assert_size_eq(worker_group.resources.size(), 2, "test_spmd_node_multiple_basic_allocation: spans 2 nodes");

    // Each allocation uses all GPUs on the node.
    for (const WorkerResources& resource : worker_group.resources) {
        assert_size_eq(resource.gpus.size(), 2, "test_spmd_node_multiple_basic_allocation: 2 GPUs per node");
        for (const GpuAllocation& gpu_alloc : resource.gpus) {
            check(gpu_alloc.used_fraction == FixedUtil::one(),
                  "test_spmd_node_multiple_basic_allocation: full GPU usage");
        }
    }
}

void test_spmd_smaller_than_node_basic_allocation() {
    // Nodes with 4 GPUs each.
    Problem problem(make_cluster(2, 16, 4, false),
                    {ProblemStage("spmd_stage", 1,
                                  WorkerShape::make_spmd_smaller_than_node(SpmdSmallerThanNodeResources(
                                      2, FixedUtil::from_num(2.0), 4)))});  // Less than 4 GPUs per node.
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0)});
    WorkerIdFactory worker_id_factory;

    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    // Should allocate multiple workers since each uses only part of a node.
    assert_greater_than(sol.num_new_workers_per_stage()[0], 0,
                        "test_spmd_smaller_than_node_basic_allocation: new workers");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0},
                  "test_spmd_smaller_than_node_basic_allocation: deleted workers");
}

void test_spmd_node_multiple_manual_request() {
    Problem problem(make_cluster(6, 8, 2, false),
                    {with_requested(ProblemStage("spmd_stage", 1,
                                                 WorkerShape::make_spmd_node_multiple(
                                                     SpmdNodeMultiple(4, FixedUtil::from_num(2.0), 2))),
                                    2)});  // Manually request 2 worker groups.
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0)});
    WorkerIdFactory worker_id_factory;

    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    // Should respect the manual request for 2 worker groups.
    assert_vec_eq(sol.num_new_workers_per_stage(), {2}, "test_spmd_node_multiple_manual_request: new groups");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0},
                  "test_spmd_node_multiple_manual_request: deleted groups");

    // Verify we have 2 worker groups.
    const curator::cosmos_xenna::scheduling::StageSolution& stage_solution = sol.stages[0];
    assert_size_eq(stage_solution.new_workers.size(), 2, "test_spmd_node_multiple_manual_request: group count");

    // Each worker group spans 2 nodes (4 GPUs / 2 GPUs per node).
    for (const ProblemWorkerGroupState& worker_group : stage_solution.new_workers) {
        assert_size_eq(worker_group.resources.size(), 2, "test_spmd_node_multiple_manual_request: nodes per group");
    }
}

void test_mixed_spmd_and_regular_pipeline() {
    Problem problem(make_cluster(4, 16, 4, false),
                    {
                        ProblemStage("cpu_stage", 1, cpu_only(FixedUtil::from_num(2.0))),
                        ProblemStage("spmd_stage", 1,
                                     WorkerShape::make_spmd_node_multiple(
                                         SpmdNodeMultiple(8, FixedUtil::from_num(2.0), 4))),  // Needs 2 nodes.
                        ProblemStage("gpu_stage", 1, whole_gpu(1, FixedUtil::from_num(2.0))),
                    });
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0), some(0.5), some(2.0)});
    WorkerIdFactory worker_id_factory;

    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    // All stages should get at least one worker or worker group.
    const std::vector<std::size_t> new_workers = sol.num_new_workers_per_stage();
    assert_greater_than(at_index(new_workers, 0), 0, "test_mixed_spmd_and_regular_pipeline: CPU stage");
    assert_greater_than(at_index(new_workers, 1), 0, "test_mixed_spmd_and_regular_pipeline: SPMD stage");
    assert_greater_than(at_index(new_workers, 2), 0, "test_mixed_spmd_and_regular_pipeline: GPU stage");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0}, "test_mixed_spmd_and_regular_pipeline: deleted");
}

void test_spmd_insufficient_resources() {
    // A small cluster that cannot fit the SPMD requirement: 1 node with 2 GPUs.
    Problem problem(make_cluster(1, 8, 2, false),
                    {with_requested(ProblemStage("spmd_stage", 1,
                                                 WorkerShape::make_spmd_node_multiple(
                                                     SpmdNodeMultiple(8, FixedUtil::from_num(2.0), 2))),
                                    1)});  // Manual request that cannot be satisfied (needs 4 nodes).
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds({some(1.0)});

    // This must fail because the manual request cannot be satisfied (Rust: panic).
    bool panicked = false;
    try {
        WorkerIdFactory local_factory;
        run_fragmentation_autoscaler(problem, state, estimates, 1.5, local_factory);
    } catch (const std::exception&) {
        panicked = true;
    }
    check(panicked, "Should panic when manual SPMD request cannot be satisfied");
}

void test_spmd_worker_removal() {
    // A problem with existing SPMD worker groups.
    Problem problem(make_cluster(4, 8, 2, false),
                    {with_requested(ProblemStage("spmd_stage", 1,
                                                 WorkerShape::make_spmd_node_multiple(
                                                     SpmdNodeMultiple(4, FixedUtil::from_num(2.0), 2))),
                                    1)});  // Request fewer than what we start with.

    // State with existing worker groups.
    const ProblemWorkerGroupState existing_worker_group(
        "existing_worker_0",
        {
            WorkerResources("node0", FixedUtil::from_num(4.0), {gpu_alloc(0, FixedUtil::one()), gpu_alloc(1, FixedUtil::one())}),
            WorkerResources("node1", FixedUtil::from_num(4.0), {gpu_alloc(0, FixedUtil::one()), gpu_alloc(1, FixedUtil::one())}),
        });
    const ProblemWorkerGroupState existing_worker_group_2(
        "existing_worker_1",
        {
            WorkerResources("node2", FixedUtil::from_num(4.0), {gpu_alloc(0, FixedUtil::one()), gpu_alloc(1, FixedUtil::one())}),
            WorkerResources("node3", FixedUtil::from_num(4.0), {gpu_alloc(0, FixedUtil::one()), gpu_alloc(1, FixedUtil::one())}),
        });

    // Start with 2 worker groups.
    const ProblemState state({ProblemStageState("spmd_stage", {existing_worker_group, existing_worker_group_2}, 2,
                                                false)});

    const Estimates estimates = estimates_from_speeds({some(1.0)});
    WorkerIdFactory worker_id_factory;

    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    // Should remove 1 worker group to match the manual request.
    assert_vec_eq(sol.num_new_workers_per_stage(), {0}, "test_spmd_worker_removal: new groups");
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {1}, "test_spmd_worker_removal: deleted groups");
}

// Adapted (see the file header): 100 nodes; the second run on the first run's state must be a no-op.
void test_large_number_of_nodes() {
    const ClusterResources cluster = make_cluster(100, 24, 8, false);

    std::vector<ProblemStage> stages;
    std::vector<OptionalDouble> speeds;
    stages.push_back(ProblemStage("stage_0", 1, cpu_only(FixedUtil::one())));
    speeds.push_back(some(1.0));
    for (std::size_t idx = 1; idx <= 14; ++idx) {
        stages.push_back(ProblemStage("stage_" + std::to_string(idx), 1,
                                      fractional_gpu(FixedUtil::from_num(0.1), FixedUtil::one())));
        speeds.push_back(some(0.5));
    }
    stages.push_back(ProblemStage("stage_15", 1, cpu_only(FixedUtil::one())));
    speeds.push_back(some(1.0));

    const Problem problem(cluster, stages);

    // Create the initial state with no workers.
    const ProblemState state = make_default_state_for_stages(problem);
    const Estimates estimates = estimates_from_speeds(speeds);

    WorkerIdFactory worker_id_factory;
    const Solution solution1 = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);

    std::vector<ProblemStageState> new_stage_states;
    for (std::size_t i = 0; i < problem.stages.size(); ++i) {
        const curator::cosmos_xenna::scheduling::StageSolution& s = solution1.stages[i];
        new_stage_states.push_back(ProblemStageState(problem.stages[i].name, s.new_workers, s.slots_per_worker, false));
    }
    const ProblemState new_state(new_stage_states);

    const Solution solution2 = run_fragmentation_autoscaler(problem, new_state, estimates, 1.5, worker_id_factory);

    const std::vector<std::size_t> zeros(problem.stages.size(), 0);
    assert_vec_eq(solution2.num_new_workers_per_stage(), zeros, "test_large_number_of_nodes: new workers");
    assert_vec_eq(solution2.num_deleted_workers_per_stage(), zeros, "test_large_number_of_nodes: deleted workers");
}

void test_mixed_pipeline_throughput_balancing() {
    // A realistic mixed pipeline with different stage speeds, to check that the autoscaler balances throughput
    // across SPMD and non-SPMD stages.
    Problem problem(
        make_cluster(8, 16, 4, false),  // 8 nodes, 16 CPUs, 4 GPUs each.
        {
            // Fast preprocessing stage (CPU-only).
            ProblemStage("preprocess", 8, cpu_only(FixedUtil::from_num(2.0))),
            // Slow inference stage (SPMD across multiple nodes).
            ProblemStage("inference", 1,
                         WorkerShape::make_spmd_node_multiple(SpmdNodeMultiple(8, FixedUtil::from_num(1.0), 4))),
            // Medium-speed postprocessing (fractional GPU).
            ProblemStage("postprocess", 4, fractional_gpu(FixedUtil::from_num(0.25), FixedUtil::from_num(1.0))),
            // Fast output stage (whole GPU).
            ProblemStage("output", 2, whole_gpu(1, FixedUtil::from_num(1.0))),
        });

    const ProblemState state = make_default_state_for_stages(problem);

    // preprocess: fast (5.0 batches/sec), inference: slow (0.1), postprocess: medium (1.0), output: fast (3.0).
    const Estimates estimates{{
        estimate(5.0, 8.0),  // 8 outputs per batch.
        estimate(0.1, 1.0),  // 1 output per batch.
        estimate(1.0, 4.0),  // 4 outputs per batch.
        estimate(3.0, 2.0),  // 2 outputs per batch.
    }};

    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 1.5, worker_id_factory);  // 50% headroom.

    // Verify all stages get workers.
    const std::vector<std::size_t> new_workers = sol.num_new_workers_per_stage();
    assert_greater_than(at_index(new_workers, 0), 0, "test_mixed_pipeline_throughput_balancing: preprocess");
    assert_greater_than(at_index(new_workers, 1), 0, "test_mixed_pipeline_throughput_balancing: inference");
    assert_greater_than(at_index(new_workers, 2), 0, "test_mixed_pipeline_throughput_balancing: postprocess");
    assert_greater_than(at_index(new_workers, 3), 0, "test_mixed_pipeline_throughput_balancing: output");

    // The inference stage (slowest, 0.1 batches/sec) should get multiple worker groups.
    assert_at_least(at_index(new_workers, 1), 2,
                    "test_mixed_pipeline_throughput_balancing: inference should get multiple worker groups");

    // Preprocess is fast (5.0 batches/sec), so it should not be over-allocated relative to inference.
    check(at_index(new_workers, 0) <= at_index(new_workers, 1) * 4,
          "test_mixed_pipeline_throughput_balancing: preprocess shouldn't be over-allocated");

    // Postprocess and output must get at least one worker each.
    assert_at_least(at_index(new_workers, 2), 1, "test_mixed_pipeline_throughput_balancing: postprocess minimum");
    assert_at_least(at_index(new_workers, 3), 1, "test_mixed_pipeline_throughput_balancing: output minimum");

    // Starting from an empty state, no workers are deleted.
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0, 0},
                  "test_mixed_pipeline_throughput_balancing: deleted workers");

    // Slots per worker should be at least 2.
    for (const curator::cosmos_xenna::scheduling::StageSolution& stage_sol : sol.stages) {
        check(stage_sol.slots_per_worker >= 2, "test_mixed_pipeline_throughput_balancing: slots per worker >= 2");
    }
}

void test_mixed_pipeline_with_manual_requests_and_scaling() {
    // A complex scenario with manual worker requests mixed with automatic scaling.
    Problem problem(
        make_cluster(6, 24, 8, false),  // 6 nodes, 24 CPUs, 8 GPUs each.
        {
            // Data loading stage with a manual request (CPU-only).
            with_requested(ProblemStage("data_loader", 16, cpu_only(FixedUtil::from_num(4.0))), 3),
            // Model inference (SPMD smaller than node), over-provisioned by 20%.
            with_over_provision(
                ProblemStage("model_inference", 1,
                             WorkerShape::make_spmd_smaller_than_node(
                                 SpmdSmallerThanNodeResources(4, FixedUtil::from_num(2.0), 8))),  // 4 GPUs in a node.
                1.2f),
            // Feature extraction (fractional GPU, auto-scale).
            ProblemStage("feature_extraction", 8,
                         fractional_gpu(FixedUtil::from_num(0.5), FixedUtil::from_num(2.0))),
            // Result aggregation with a manual request (whole GPU).
            with_requested(ProblemStage("aggregation", 4, whole_gpu(2, FixedUtil::from_num(4.0))), 2),
            // Final output (SPMD across multiple nodes, auto-scale).
            ProblemStage("output_processing", 1,
                         WorkerShape::make_spmd_node_multiple(SpmdNodeMultiple(16, FixedUtil::from_num(1.0), 8))),
        });

    const ProblemState state = make_default_state_for_stages(problem);

    // Realistic speeds, with some stages as bottlenecks.
    const Estimates estimates{{
        estimate(2.0, 16.0),
        estimate(0.5, 1.0),  // Slow inference.
        estimate(1.5, 8.0),
        estimate(1.0, 4.0),
        estimate(0.8, 1.0),  // Another bottleneck.
    }};

    WorkerIdFactory worker_id_factory;
    const Solution sol = run_fragmentation_autoscaler(problem, state, estimates, 2.0, worker_id_factory);  // 100% headroom.

    const std::vector<std::size_t> new_workers = sol.num_new_workers_per_stage();

    // Manual requests are respected exactly.
    assert_size_eq(at_index(new_workers, 0), 3, "test_mixed_pipeline_with_manual_requests_and_scaling: data_loader");
    assert_size_eq(at_index(new_workers, 3), 2, "test_mixed_pipeline_with_manual_requests_and_scaling: aggregation");

    // Auto-scaled stages get reasonable allocations.
    assert_greater_than(at_index(new_workers, 1), 0,
                        "test_mixed_pipeline_with_manual_requests_and_scaling: model_inference");
    assert_greater_than(at_index(new_workers, 2), 0,
                        "test_mixed_pipeline_with_manual_requests_and_scaling: feature_extraction");
    assert_greater_than(at_index(new_workers, 4), 0,
                        "test_mixed_pipeline_with_manual_requests_and_scaling: output_processing");

    // Slow stages should get workers to balance throughput.
    assert_at_least(at_index(new_workers, 1), 1, "test_mixed_pipeline_with_manual_requests_and_scaling: slow inference");
    assert_at_least(at_index(new_workers, 4), 1, "test_mixed_pipeline_with_manual_requests_and_scaling: slow output");
    assert_at_least(at_index(new_workers, 2), 1, "test_mixed_pipeline_with_manual_requests_and_scaling: feature");

    // No deletions from an empty start.
    assert_vec_eq(sol.num_deleted_workers_per_stage(), {0, 0, 0, 0, 0},
                  "test_mixed_pipeline_with_manual_requests_and_scaling: deleted workers");

    // Slots are reasonable.
    for (const curator::cosmos_xenna::scheduling::StageSolution& stage_sol : sol.stages) {
        check(stage_sol.slots_per_worker >= 2, "test_mixed_pipeline_with_manual_requests_and_scaling: slots >= 2");
    }

    // Rough GPU usage check (approximate, because of SPMD). Same f32 expression order as the Rust test.
    const std::size_t total_cluster_gpus = 6 * 8;  // 48 GPUs in total.
    const float estimated_gpu_usage = static_cast<float>(at_index(new_workers, 1) * 4) +  // model inference
                                      static_cast<float>(at_index(new_workers, 2)) * 0.5f +  // feature extraction
                                      static_cast<float>(at_index(new_workers, 3) * 2) +  // aggregation
                                      static_cast<float>(at_index(new_workers, 4) * 16);  // output processing
    check(estimated_gpu_usage <= static_cast<float>(total_cluster_gpus),
          "test_mixed_pipeline_with_manual_requests_and_scaling: GPU usage " +
              std::to_string(estimated_gpu_usage) + " exceeds " + std::to_string(total_cluster_gpus));
}

}  // namespace

int main() {
    struct TestCase {
        const char* name;
        void (*run)();
    };
    const TestCase tests[] = {
        {"test_speed_estimator_basic", test_speed_estimator_basic},
        {"test_speed_estimator_window", test_speed_estimator_window},
        {"test_calculate_slots_no_speeds", test_calculate_slots_no_speeds},
        {"test_calculate_slots_with_speeds", test_calculate_slots_with_speeds},
        {"test_calculate_slots_respects_minimum", test_calculate_slots_respects_minimum},
        {"test_simple_autoscaling_cpu_only", test_simple_autoscaling_cpu_only},
        {"test_manual_worker_count_respected", test_manual_worker_count_respected},
        {"test_manual_worker_count_respected_single_stage", test_manual_worker_count_respected_single_stage},
        {"test_minimum_one_worker_per_stage", test_minimum_one_worker_per_stage},
        {"test_gpu_fragmentation_awareness", test_gpu_fragmentation_awareness},
        {"test_overallocation_target", test_overallocation_target},
        {"test_spmd_node_multiple_basic_allocation", test_spmd_node_multiple_basic_allocation},
        {"test_spmd_smaller_than_node_basic_allocation", test_spmd_smaller_than_node_basic_allocation},
        {"test_spmd_node_multiple_manual_request", test_spmd_node_multiple_manual_request},
        {"test_mixed_spmd_and_regular_pipeline", test_mixed_spmd_and_regular_pipeline},
        {"test_spmd_insufficient_resources", test_spmd_insufficient_resources},
        {"test_spmd_worker_removal", test_spmd_worker_removal},
        {"test_large_number_of_nodes", test_large_number_of_nodes},
        {"test_mixed_pipeline_throughput_balancing", test_mixed_pipeline_throughput_balancing},
        {"test_mixed_pipeline_with_manual_requests_and_scaling", test_mixed_pipeline_with_manual_requests_and_scaling},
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
    std::cout << (total - failures) << "/" << total << " autoscaling algorithm tests passed\n";
    return failures == 0 ? 0 : 1;
}
