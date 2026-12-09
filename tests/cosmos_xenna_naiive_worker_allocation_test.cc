// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/naiive_worker_allocation.rs (its #[cfg(test)] module).
// One check function per Rust #[test], same name, same expected values as the Rust asserts.
// Rust println! output is printed to stdout the same way.

#include "curator/third_party/cosmos_xenna/scheduling/naiive_worker_allocation.h"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using curator::cosmos_xenna::scheduling::AllocationProblem;
using curator::cosmos_xenna::scheduling::AllocationProblemStage;
using curator::cosmos_xenna::scheduling::AllocationResult;
using curator::cosmos_xenna::scheduling::NaiiveAllocationError;
using curator::cosmos_xenna::scheduling::PoolOfResources;
using curator::cosmos_xenna::scheduling::solve_allocation;

// assert!/assert_eq! equivalents: a failed check throws, the runner records it and moves on.
void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// Rust resources::PoolOfResources { cpus, gpus } (f32).
PoolOfResources pool(float cpus, float gpus) { return PoolOfResources(cpus, gpus); }

// Rust stage(name, bps, returns, batch, res, None).
AllocationProblemStage stage(const char* name, double bps, double returns, std::uint32_t batch, PoolOfResources res) {
    AllocationProblemStage s;
    s.name = name;
    s.batches_per_second_per_worker = bps;
    s.num_returns_per_batch = returns;
    s.stage_batch_size = batch;
    s.resources_per_worker = res;
    s.has_requested_num_workers = false;
    return s;
}

// Rust stage(name, bps, returns, batch, res, Some(requested)).
AllocationProblemStage stage_manual(const char* name, double bps, double returns, std::uint32_t batch,
                                    PoolOfResources res, std::size_t requested) {
    AllocationProblemStage s = stage(name, bps, returns, batch, res);
    s.has_requested_num_workers = true;
    s.requested_num_workers = requested;
    return s;
}

// Rust assert_allocation_result(result, expected_workers, None, tolerance).
void assert_allocation_result(const AllocationResult& result, const std::vector<std::size_t>& expected_workers,
                              double tolerance) {
    check(result.stages.size() == expected_workers.size(), "stage count");
    for (std::size_t i = 0; i < expected_workers.size(); ++i) {
        check(result.stages[i].num_workers == expected_workers[i],
              "num_workers of stage " + std::to_string(i) + ": expected " + std::to_string(expected_workers[i]) +
                  ", got " + std::to_string(result.stages[i].num_workers));
    }
    (void)tolerance;
}

// Rust assert_allocation_result(result, expected_workers, Some(expected_throughput), tolerance).
void assert_allocation_result(const AllocationResult& result, const std::vector<std::size_t>& expected_workers,
                              double expected_throughput, double tolerance) {
    assert_allocation_result(result, expected_workers, tolerance);
    check(std::fabs(result.throughput - expected_throughput) < tolerance,
          "throughput: expected about " + std::to_string(expected_throughput) + ", got " +
              std::to_string(result.throughput));
}

// Rust `.unwrap_err()` followed by a match on the variant: solve must throw an error of this kind.
void expect_error(const AllocationProblem& problem, NaiiveAllocationError::Kind expected, const char* what) {
    try {
        solve_allocation(problem);
    } catch (const NaiiveAllocationError& error) {
        check(error.kind() == expected, std::string(what) + ": wrong error variant");
        return;
    }
    throw std::runtime_error(std::string(what) + ": expected an error, got a result");
}

void test_single_stage_allocation() {
    // Test basic allocation with a single stage
    // Expected: All available resources go to the single stage
    AllocationProblem problem;
    problem.stages = {stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f))};
    problem.cluster_resources = pool(5.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    // With 5 CPUs available and 1 CPU per worker, we should get 5 workers
    // Throughput = 5 workers * 1 batch/sec/worker * 1 return/batch * 1 item/batch = 5.0
    assert_allocation_result(result, {5}, 5.0, 1e-6);
}

void test_two_stage_equal_speed() {
    // Test allocation with two stages of equal processing speed
    // Expected: Resources split evenly to balance throughput
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(6.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    // With equal speeds, resources split evenly: 3 workers each
    // Bottleneck throughput = min(3, 3) = 3.0
    assert_allocation_result(result, {3, 3}, 3.0, 1e-6);
}

void test_two_stage_different_speed() {
    // Test allocation with stages of different processing speeds
    // Expected: Slower stage gets more workers to balance throughput
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),  // Slower: 1 batch/sec/worker
        stage("B", 2.0, 1.0, 1, pool(1.0f, 0.0f)),  // Faster: 2 batch/sec/worker
    };
    problem.cluster_resources = pool(6.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    // Stage A needs more workers since it's slower: 4 workers @ 1.0 = 4.0 throughput
    // Stage B needs fewer workers since it's faster: 2 workers @ 2.0 = 4.0 throughput
    assert_allocation_result(result, {4, 2}, 4.0, 1e-6);
}

void test_three_stage_multiple_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(0.5f, 1.0f)),
        stage("B", 2.0, 1.0, 1, pool(1.0f, 2.0f)),
        stage("C", 3.0, 1.0, 1, pool(1.5f, 3.0f)),
    };
    problem.cluster_resources = pool(10.0f, 20.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {6, 3, 2}, 6.0, 1e-6);
}

void test_minimum_one_worker_per_stage() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 10.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(3.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {2, 1}, 2.0, 1e-6);
}

void test_resource_limited_allocation() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 2.0f)),
        stage("B", 1.0, 1.0, 1, pool(2.0f, 1.0f)),
    };
    problem.cluster_resources = pool(10.0f, 10.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {3, 3}, 3.0, 1e-1);
}

void test_infeasible_problem() {
    AllocationProblem problem;
    problem.stages = {stage("A", 1.0, 1.0, 1, pool(2.0f, 0.0f))};
    problem.cluster_resources = pool(1.0f, 0.0f);
    expect_error(problem, NaiiveAllocationError::Kind::NoFeasibleSolution, "test_infeasible_problem");
}

void test_manual_and_auto_stages() {
    AllocationProblem problem;
    problem.stages = {
        stage_manual("A", 1.0, 1.0, 1, pool(1.0f, 0.0f), 3),
        stage("B", 2.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(10.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {3, 7}, 3.0, 1e-1);
    check(result.stages[0].problem.was_manually_specified(), "A is manually specified");
    check(!result.stages[1].problem.was_manually_specified(), "B is not manually specified");
}

void test_extreme_speed_differences() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 0.1, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 100.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(20.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {19, 1}, 1.9, 1e-1);
}

void test_one_stage_dominates_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(0.1f, 0.1f)),
        stage("B", 1.0, 1.0, 1, pool(10.0f, 10.0f)),
    };
    problem.cluster_resources = pool(100.0f, 100.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {9, 9}, 9.0, 1e-1);
}

void test_zero_speed_stage() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 0.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(100.0f, 0.0f);
    expect_error(problem, NaiiveAllocationError::Kind::InvalidStage, "test_zero_speed_stage");
}

void test_very_small_resource_requirement() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(0.001f, 0.0f)),
        stage("B", 1.0, 1.0, 1, pool(0.001f, 0.0f)),
    };
    problem.cluster_resources = pool(1.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    std::cout << "result: " << result.to_debug_str() << '\n';
    assert_allocation_result(result, {500, 500}, 500.0, 1e-1);
}

void test_very_large_resource_requirement() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1e6f, 0.0f)),
        stage("B", 1.0, 1.0, 1, pool(1e6f, 0.0f)),
    };
    problem.cluster_resources = pool(3e6f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {1, 1}, 1.0, 1e-1);
}

void test_exact_resource_match() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 2.0f)),
        stage("B", 1.0, 1.0, 1, pool(2.0f, 1.0f)),
    };
    problem.cluster_resources = pool(9.0f, 9.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {3, 3}, 3.0, 1e-1);
}

void test_fractional_resource_requirements() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(0.3f, 0.7f)),
        stage("B", 1.0, 1.0, 1, pool(0.7f, 0.3f)),
    };
    problem.cluster_resources = pool(10.0f, 10.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {10, 10}, 10.0, 1e-1);
}

void test_overallocation_limited_by_single_resource() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.1f)),
        stage("B", 1.0, 1.0, 1, pool(1.0f, 0.1f)),
    };
    problem.cluster_resources = pool(300.0f, 15.0f);
    const AllocationResult result = solve_allocation(problem);
    std::cout << "result: " << result.to_debug_str() << '\n';
    assert_allocation_result(result, {75, 75}, 75.0, 1e-1);
}

void test_single_manual_stage() {
    AllocationProblem problem;
    problem.stages = {stage_manual("A", 1.0, 1.0, 1, pool(1.0f, 0.0f), 5)};
    problem.cluster_resources = pool(10.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {5}, 5.0, 1e-6);
    check(result.stages[0].problem.was_manually_specified(), "A is manually specified");
}

void test_multiple_manual_stages() {
    AllocationProblem problem;
    problem.stages = {
        stage_manual("A", 1.0, 1.0, 1, pool(1.0f, 0.0f), 2),
        stage_manual("B", 2.0, 1.0, 1, pool(1.0f, 0.0f), 3),
        stage("C", 3.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(10.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {2, 3, 5}, 2.0, 1e-1);
    check(result.stages[0].problem.was_manually_specified(), "A is manually specified");
    check(result.stages[1].problem.was_manually_specified(), "B is manually specified");
    check(!result.stages[2].problem.was_manually_specified(), "C is not manually specified");
}

void test_manual_stages_exceed_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage_manual("A", 1.0, 1.0, 1, pool(2.0f, 0.0f), 3),
        stage_manual("B", 2.0, 1.0, 1, pool(1.0f, 0.0f), 5),
    };
    problem.cluster_resources = pool(10.0f, 0.0f);
    expect_error(problem, NaiiveAllocationError::Kind::NoFeasibleSolution, "test_manual_stages_exceed_resources");
}

void test_manual_stages_use_all_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage_manual("A", 1.0, 1.0, 1, pool(2.0f, 0.0f), 3),
        stage_manual("B", 2.0, 1.0, 1, pool(1.0f, 0.0f), 4),
        stage("C", 3.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(10.0f, 0.0f);
    expect_error(problem, NaiiveAllocationError::Kind::NoFeasibleSolution, "test_manual_stages_use_all_resources");
}

void test_manual_stages_with_multiple_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage_manual("A", 1.0, 1.0, 1, pool(1.0f, 2.0f), 2),
        stage("B", 2.0, 1.0, 1, pool(2.0f, 1.0f)),
        stage("C", 3.0, 1.0, 1, pool(1.0f, 1.0f)),
    };
    problem.cluster_resources = pool(10.0f, 10.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {2, 3, 2}, 2.0, 1e-1);
    check(result.stages[0].problem.was_manually_specified(), "A is manually specified");
    check(!result.stages[1].problem.was_manually_specified(), "B is not manually specified");
    check(!result.stages[2].problem.was_manually_specified(), "C is not manually specified");
}

void test_dont_overallocate() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 10.0, 1.0, 1, pool(1.0f, 1.0f)),
    };
    problem.cluster_resources = pool(10000.0f, 8.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {80, 8}, 80.0, 1e-1);
}

void test_dont_overallocate_multiple_stages() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 2.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("C", 3.0, 1.0, 1, pool(1.0f, 1.0f)),
    };
    problem.cluster_resources = pool(1000.0f, 10.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {30, 15, 10}, 30.0, 1e-1);
}

void test_dont_overallocate_limited_by_resources() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 2.0, 1.0, 1, pool(2.0f, 1.0f)),
    };
    problem.cluster_resources = pool(60.0f, 10.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {20, 10}, 20.0, 1e-1);
}

void test_unbalanced_batching() {
    AllocationProblem problem;
    problem.stages = {
        stage("A", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
        stage("B", 1.0, 1000.0, 1, pool(1.0f, 0.0f)),
        stage("C", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(1000.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {1, 1, 998}, 1e-1);
}

void test_simple_batching() {
    AllocationProblem problem;
    problem.stages = {
        // Stage A: 1 bps, batch size 10
        stage("A", 1.0, 1.0, 10, pool(1.0f, 0.0f)),
        // Stage B: 1 bps, batch size 1
        stage("B", 1.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(1000.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {500, 500}, 1e-1);
}

void test_simple_batching_2() {
    AllocationProblem problem;
    problem.stages = {
        // A: 2 bps, returns 1000, batch size 10
        stage("A", 2.0, 1000.0, 10, pool(1.0f, 0.0f)),
        // B: 2 bps, returns 1, batch size 1
        stage("B", 2.0, 1.0, 1, pool(1.0f, 0.0f)),
        // C: 2 bps, returns 10, batch size 1000
        stage("C", 2.0, 10.0, 1000, pool(1.0f, 0.0f)),
        // D: 2 bps, returns 1, batch size 1
        stage("D", 2.0, 1.0, 1, pool(1.0f, 0.0f)),
    };
    problem.cluster_resources = pool(1000.0f, 0.0f);
    const AllocationResult result = solve_allocation(problem);
    assert_allocation_result(result, {1, 988, 1, 10}, 1e-1);
}

struct TestCase {
    const char* name;
    void (*run)();
};

}  // namespace

int main() {
    const TestCase tests[] = {
        {"test_single_stage_allocation", test_single_stage_allocation},
        {"test_two_stage_equal_speed", test_two_stage_equal_speed},
        {"test_two_stage_different_speed", test_two_stage_different_speed},
        {"test_three_stage_multiple_resources", test_three_stage_multiple_resources},
        {"test_minimum_one_worker_per_stage", test_minimum_one_worker_per_stage},
        {"test_resource_limited_allocation", test_resource_limited_allocation},
        {"test_infeasible_problem", test_infeasible_problem},
        {"test_manual_and_auto_stages", test_manual_and_auto_stages},
        {"test_extreme_speed_differences", test_extreme_speed_differences},
        {"test_one_stage_dominates_resources", test_one_stage_dominates_resources},
        {"test_zero_speed_stage", test_zero_speed_stage},
        {"test_very_small_resource_requirement", test_very_small_resource_requirement},
        {"test_very_large_resource_requirement", test_very_large_resource_requirement},
        {"test_exact_resource_match", test_exact_resource_match},
        {"test_fractional_resource_requirements", test_fractional_resource_requirements},
        {"test_overallocation_limited_by_single_resource", test_overallocation_limited_by_single_resource},
        {"test_single_manual_stage", test_single_manual_stage},
        {"test_multiple_manual_stages", test_multiple_manual_stages},
        {"test_manual_stages_exceed_resources", test_manual_stages_exceed_resources},
        {"test_manual_stages_use_all_resources", test_manual_stages_use_all_resources},
        {"test_manual_stages_with_multiple_resources", test_manual_stages_with_multiple_resources},
        {"test_dont_overallocate", test_dont_overallocate},
        {"test_dont_overallocate_multiple_stages", test_dont_overallocate_multiple_stages},
        {"test_dont_overallocate_limited_by_resources", test_dont_overallocate_limited_by_resources},
        {"test_unbalanced_batching", test_unbalanced_batching},
        {"test_simple_batching", test_simple_batching},
        {"test_simple_batching_2", test_simple_batching_2},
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
    std::cout << (total - failures) << "/" << total << " naiive worker allocation tests passed\n";
    return failures == 0 ? 0 : 1;
}
