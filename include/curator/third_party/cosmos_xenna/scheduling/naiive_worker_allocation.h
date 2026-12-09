#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_NAIIVE_WORKER_ALLOCATION_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_NAIIVE_WORKER_ALLOCATION_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/naiive_worker_allocation.rs, everything before its
// #[cfg(test)] module (the first 851 lines of the file). The checks are in
// tests/cosmos_xenna_naiive_worker_allocation_test.cc, one per Rust #[test].
//
// Ported (same names as the Rust items, unless noted):
//   AllocationProblemStage (+ was_manually_specified), AllocationProblem, AllocationResultStage (+ name,
//   throughput_per_worker, total_throughput, total_resource_usage), AllocationResult (+ to_debug_str),
//   solve_allocation, calculate_input_samples_per_sample.
//   Rust AllocationError is NaiiveAllocationError here: scheduling/resources.h already declares an
//   AllocationError in this namespace, so the name is changed to avoid a clash.
//   The Rust private items are in naiive_worker_allocation.cc: AllocationProblemStage::validate (a free
//   function there), solve_allocation_with_no_manual_stages, and the MILP solver described below.
//
// Not ported:
//   * pyo3 and serde: this Rust file uses neither, so nothing is skipped for them.
//   * comfy_table: to_debug_str renders a plain ASCII table with the same headers and cells (no UTF8_FULL
//     preset, no round corners, no dynamic width wrapping). Same choice as the other ports in this directory.
//   * The Rust doc examples (```rust blocks) are not ported as code.
//
// Solver (replaces the Rust crate good_lp with its default_solver, microlp, locked to 0.2.11 in cosmos-xenna):
//   * The variables, constraints and objective are the ones built by solve_allocation_with_no_manual_stages:
//     z, x_i (integer, >= 1), t_i, s_i, with the same objective z - 0.001 * sum(s_i). See the .cc file.
//   * The MILP is solved by an own dense two-phase simplex (Bland's rule) plus depth-first branch and bound
//     (lowest-index fractional variable, the "down" branch explored first). This is not a port of microlp's
//     code. Tolerances are scaled by the problem: feasibility by the largest right-hand side, reduced costs by
//     the largest objective coefficient, ratio ties relatively. Absolute 1e-9 tolerances were not enough for
//     right-hand sides near 2e9.
//   * When the integer optimum is unique, the worker counts are the same as the Rust result. When several
//     integer points tie on the objective, the returned point may differ from microlp's.
//   * Known difference: the branch and bound has a node limit of 100000. Problems whose stages need neither CPU
//     nor GPU have worker bounds of 2^31 - 1, and the search for the integer optimum then can exceed the limit.
//     Such a problem returns NoFeasibleSolution where Rust returns a solution. Found by differential testing
//     against Rust on 200000 random problems: 2 of 200000 (see the report of this port). Exploring the up branch
//     first fixes one of them but breaks the Rust test test_very_small_resource_requirement, so it is not used.
//   * Integer variables (the x_i) have the upper bound i32::MAX (2147483647), as good_lp's microlp backend gives
//     them (its max is `as i32`, and the Rust code leaves max unbounded). So a stage that needs no CPU and no
//     GPU gets 2147483647 workers, as in Rust, instead of an unbounded problem.
//   * Every other solver failure (infeasible, or the branch-and-bound node limit) gives NoFeasibleSolution,
//     as the Rust map_err does.
//   * Worker counts are the solver's x values rounded half away from zero (Rust f64::round, C++ std::round).
//
// Error model and type mapping:
//   * Rust Result<T, AllocationError>: the function returns T and throws NaiiveAllocationError (std::exception).
//   * Rust Option<usize> requested_num_workers: has_requested_num_workers flag plus the value (false is None),
//     as in resources.h.
//   * Rust assert_eq! in calculate_input_samples_per_sample and in the solver: std::logic_error.
//   * Rust f64::min in solve_allocation: a NaN operand is skipped and the other operand returned (rust_f64_min
//     in the .cc file). std::min would not do this.
//   * Rust takes AllocationProblem by value (the stages are moved). C++ takes it by const reference and copies.
//   * f32 values (PoolOfResources, cluster resources) are float as in Rust. The MILP and throughput arithmetic
//     is f64 as in Rust. The f32 to f64 conversion of a resource value is exact, as in Rust's `as f64`.
//   * Rust format!("{:.N}") in to_debug_str: the .cc file formats with printf "%.Nf", which rounds the exact
//     binary value and breaks exact ties to even, as Rust does. NaN and infinity print as Rust does.

#include <cstddef>
#include <cstdint>
#include <exception>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"


namespace curator {
namespace cosmos_xenna {
namespace scheduling {

// Rust AllocationError. Thrown by solve_allocation. Display texts follow the thiserror attributes.
class NaiiveAllocationError : public std::exception {
public:
    enum class Kind { NoFeasibleSolution, InvalidStage };

    static NaiiveAllocationError no_feasible_solution();
    static NaiiveAllocationError invalid_stage(std::string stage, std::string reason);

    Kind kind() const { return kind_; }
    // Valid for InvalidStage.
    const std::string& stage() const { return stage_; }
    // Valid for InvalidStage.
    const std::string& reason() const { return reason_; }
    const char* what() const noexcept override { return message_.c_str(); }

private:
    NaiiveAllocationError(Kind kind, std::string stage, std::string reason, std::string message);

    Kind kind_;
    std::string stage_;
    std::string reason_;
    std::string message_;
};

// Represents a single stage in the resource allocation problem.
struct AllocationProblemStage {
    std::string name;
    // Processing speed in batches per second per worker. Must be positive.
    double batches_per_second_per_worker = 0.0;
    // Average number of output items per input batch. Must be positive.
    double num_returns_per_batch = 0.0;
    // Number of input items processed together in a single batch. Must be positive.
    std::uint32_t stage_batch_size = 0;
    // Resource requirements per worker instance.
    PoolOfResources resources_per_worker;
    // Rust Option<usize>: when true, exactly requested_num_workers workers are allocated to this stage.
    bool has_requested_num_workers = false;
    std::size_t requested_num_workers = 0;

    AllocationProblemStage() = default;

    // True when the worker count is fixed by the user (Rust was_manually_specified).
    bool was_manually_specified() const { return has_requested_num_workers; }
};

// A complete resource allocation problem.
struct AllocationProblem {
    std::vector<AllocationProblemStage> stages;
    PoolOfResources cluster_resources;

    AllocationProblem() = default;
};

// The solved allocation for a single stage.
struct AllocationResultStage {
    AllocationProblemStage problem;
    // Number of workers allocated to this stage.
    std::size_t num_workers = 0;
    // How many first-stage input samples are needed to generate one input sample for this stage.
    double input_samples_per_sample = 0.0;

    AllocationResultStage() = default;
    AllocationResultStage(AllocationProblemStage stage_problem, std::size_t workers, double samples_per_sample)
        : problem(std::move(stage_problem)), num_workers(workers), input_samples_per_sample(samples_per_sample) {}

    // The stage identifier (problem.name).
    const std::string& name() const { return problem.name; }
    // problem.batches_per_second_per_worker * problem.num_returns_per_batch.
    double throughput_per_worker() const;
    // throughput_per_worker() * num_workers.
    double total_throughput() const;
    // problem.resources_per_worker * num_workers (f32).
    PoolOfResources total_resource_usage() const;
};

// The complete result of the allocation.
struct AllocationResult {
    std::vector<AllocationResultStage> stages;
    PoolOfResources cluster_resources;
    // Minimum of the stage total throughputs (the bottleneck), after normalization.
    double throughput = 0.0;

    AllocationResult() = default;

    // Human-readable table: "Allocation Result (Throughput: X):" followed by one row per stage. The Rust code
    // draws it with comfy_table (UTF8_FULL, round corners); this port draws a plain ASCII table with the same
    // twelve columns and cell texts. No trailing newline, as Rust's Display of the table.
    std::string to_debug_str() const;
};

// Solve the complete resource allocation problem, handling both manual and auto-scaling stages.
//
// Throws NaiiveAllocationError::InvalidStage when a stage has a non-positive speed, return count or batch size
// (the first invalid stage in order), and NaiiveAllocationError::NoFeasibleSolution when the manual stages do not
// fit the cluster or the MILP has no feasible or bounded optimum.
AllocationResult solve_allocation(const AllocationProblem& problem);

// Normalization factors for inter-stage sample flow. result[0] is 1.0. result[i] = result[i-1] *
// (batch_sizes[i-1] / num_returns_per_batch[i-1]). An empty pipeline gives an empty result.
// Throws std::logic_error when the two slices differ in length (Rust assert_eq!).
std::vector<double> calculate_input_samples_per_sample(const std::vector<std::uint32_t>& batch_sizes,
                                                       const std::vector<double>& num_returns_per_batch);

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
