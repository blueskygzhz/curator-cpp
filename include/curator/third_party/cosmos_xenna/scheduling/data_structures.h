#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_DATA_STRUCTURES_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_DATA_STRUCTURES_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/data_structures.rs (the whole file; it has no
// #[cfg(test)] module). The checks are in tests/cosmos_xenna_data_structures_test.cc, one per Rust function.
//
// Ported (same names as the Rust items):
//   ProblemStage, ProblemWorkerGroupState, ProblemStageState, ProblemState, Problem, StageSolution, Solution,
//   ProblemStateAndSolution, TaskMeasurement, StageMeasurements, Measurements, and the Display impls of
//   ProblemState, Solution and ProblemStateAndSolution (C++ operator<<, see below).
//   The resource types (WorkerResources, WorkerGroup, Worker, ClusterResources, WorkerShape) come from
//   scheduling/resources.h.
//
// Not ported:
//   * pyo3: #[pyclass], #[pymethods], #[pyo3(get, set)] (get_all/set_all), #[new], #[staticmethod], the
//     py_new constructors, register_module and ImportablePyModuleBuilder. The C++ constructors take the same
//     values as the Rust new/py_new functions.
//   * serde: the Serialize/Deserialize derives on ProblemWorkerGroupState, and its serialize()/deserialize()
//     (JSON). Nothing in this header reads or writes JSON.
//
// Error model and type mapping:
//   * Rust Option<T>: a has_<field> flag plus the value (false is None), as in resources.h. ProblemStage
//     starts with both Options set to None. The flags are public fields; set them to Some.
//   * Rust Vec<T>: std::vector. usize: std::size_t. f32: float. f64: double. u32: std::uint32_t.
//   * Rust panics (to_worker with multiple allocations, indexing an empty allocation list) are
//     std::logic_error. The Rust code panics on zero allocations too (resources[0] on an empty Vec), so the C++
//     port throws on that case as well.
//   * make_from_worker_group_state and make_from_worker_state take their argument by const reference. The Rust
//     functions take it by value and move the fields; the C++ versions copy them.
//
// Display (Rust impl Display, which uses comfy_table):
//   * operator<< writes the same text as Rust's Display: "No changes in allocation" for an empty Solution, the
//     same column headers, the same row contents, and "Problem State and Result:" for ProblemStateAndSolution.
//   * The table is comfy_table's default style. Table::new() loads the ASCII_FULL preset, and the Rust code
//     does not change it, so the borders are ASCII: "+---+" top and bottom, "+===+" under the header,
//     "|---+---|" between rows, "|" between cells. It is not UTF8_FULL. The C++ port reproduces ASCII_FULL
//     itself (no comfy_table). Differences:
//       - No ContentArrangement::Dynamic wrapping. comfy_table only wraps when it has a width, which is
//         the terminal width of a TTY; non-TTY output (the usual case here) is never wrapped.
//       - Column widths count bytes, not terminal display columns. Non-ASCII text (e.g. a node name) can
//         misalign relative to comfy_table.
//     Float cells follow Rust: CPUs as format!("{:.2}", f32), GPU fractions as format!("{:.2}", FixedUtil).
//     FixedUtil's Display rounds the exact value half to even, and so does the printf-based port.

#include <cstddef>
#include <cstdint>
#include <ostream>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

// --------------------
// Problem description
// --------------------

// A discrete step in the processing pipeline that requires a specific worker shape.
struct ProblemStage {
    std::string name;
    std::size_t stage_batch_size = 0;
    WorkerShape worker_shape;
    // Rust Option<usize>: the exact number of workers requested for the stage when set.
    bool has_requested_num_workers = false;
    std::size_t requested_num_workers = 0;
    // Rust Option<f32>.
    bool has_over_provision_factor = false;
    float over_provision_factor = 0.0f;

    // Rust ProblemStage::new with both Options None. Set the has_* flags to pass Some values.
    ProblemStage(std::string stage_name, std::size_t batch_size, WorkerShape shape);
};

// The workers of one stage that a worker group owns: one WorkerResources per allocation.
struct ProblemWorkerGroupState {
    std::string id;
    std::vector<WorkerResources> resources;

    ProblemWorkerGroupState() = default;
    // Rust ProblemWorkerGroupState::py_new.
    ProblemWorkerGroupState(std::string group_id, std::vector<WorkerResources> allocations);

    // Rust make_from_worker_group_state: id and allocations of a WorkerGroup.
    static ProblemWorkerGroupState make_from_worker_group_state(const WorkerGroup& state);
    // Rust make_from_worker_state: a single allocation.
    static ProblemWorkerGroupState make_from_worker_state(const Worker& state);

    // Rust to_worker_group: all allocations are kept.
    WorkerGroup to_worker_group(const std::string& stage_name) const;
    // Rust to_worker: throws std::logic_error when resources has more than one entry (the Rust code panics),
    // and also when it has none (the Rust code panics on the index).
    Worker to_worker(const std::string& stage_name) const;
};

// The state of one stage: its worker groups and slot count.
struct ProblemStageState {
    std::string stage_name;
    std::vector<ProblemWorkerGroupState> worker_groups;
    std::size_t slots_per_worker = 0;
    bool is_finished = false;

    ProblemStageState() = default;
    // Rust ProblemStageState::py_new.
    ProblemStageState(std::string name, std::vector<ProblemWorkerGroupState> groups, std::size_t slots,
                      bool finished);

    // Rust num_workers: the number of worker groups.
    std::size_t num_workers() const;
};

// A snapshot of all stages and their current allocations.
struct ProblemState {
    std::vector<ProblemStageState> stages;

    ProblemState() = default;
    // Rust ProblemState::new.
    explicit ProblemState(std::vector<ProblemStageState> stage_states);
};

// The complete allocation problem: cluster resources and the stages to allocate.
struct Problem {
    ClusterResources cluster_resources;
    std::vector<ProblemStage> stages;

    // Rust Problem::py_new.
    Problem(ClusterResources cluster, std::vector<ProblemStage> stage_list);
};

// --------------------
// Solution
// --------------------

// The changes to one stage.
struct StageSolution {
    std::size_t slots_per_worker = 0;
    std::vector<ProblemWorkerGroupState> new_workers;
    std::vector<ProblemWorkerGroupState> deleted_workers;

    StageSolution() = default;
    // Rust StageSolution::new: empty new_workers and deleted_workers.
    explicit StageSolution(std::size_t slots);
};

// The changes to all stages.
struct Solution {
    std::vector<StageSolution> stages;

    // Rust num_new_workers_per_stage: new_workers.size() for each stage, in order.
    std::vector<std::size_t> num_new_workers_per_stage() const;
    // Rust num_deleted_workers_per_stage: deleted_workers.size() for each stage, in order.
    std::vector<std::size_t> num_deleted_workers_per_stage() const;
};

// The state together with the proposed changes.
struct ProblemStateAndSolution {
    ProblemState state;
    Solution result;

    ProblemStateAndSolution(ProblemState current_state, Solution solution);
};

// --------------------
// Measurements
// --------------------

// Timing of one task.
struct TaskMeasurement {
    double start_time = 0.0;
    double end_time = 0.0;
    std::uint32_t num_returns = 0;

    TaskMeasurement() = default;
    // Rust TaskMeasurement::new.
    TaskMeasurement(double start, double end, std::uint32_t returns);

    // Rust duration: end_time - start_time, in seconds.
    double duration() const;
};

// Timings of all the tasks in one stage.
struct StageMeasurements {
    std::vector<TaskMeasurement> task_measurements;

    StageMeasurements() = default;
    // Rust StageMeasurements::new.
    explicit StageMeasurements(std::vector<TaskMeasurement> tasks);
};

// Timings of all stages, taken at `time`.
struct Measurements {
    double time = 0.0;
    std::vector<StageMeasurements> stages;

    Measurements() = default;
    // Rust Measurements::new.
    Measurements(double timestamp, std::vector<StageMeasurements> stage_measurements);
};

// --------------------
// Display (Rust impl Display)
// --------------------

// Writes the table of ProblemState (columns: Stage, Worker ID, Node, CPUs, GPUs). A worker group with several
// allocations gets the ids "<id>-<index>".
std::ostream& operator<<(std::ostream& os, const ProblemState& state);

// Writes "No changes in allocation" when there are no stages, otherwise the table of the changes (columns:
// Stage, Action, Worker ID, Node, CPUs, GPUs). New workers come before deleted workers within a stage.
std::ostream& operator<<(std::ostream& os, const Solution& solution);

// Writes "Problem State and Result:", then "State:" and the state table, then "Result:" and the solution.
std::ostream& operator<<(std::ostream& os, const ProblemStateAndSolution& state_and_solution);

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
