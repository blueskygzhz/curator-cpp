// Checks for cosmos-xenna v0.2.0 src/pipelines/private/scheduling/data_structures.rs. That file has no
// #[cfg(test)] module, so the expectations are derived from the Rust source, not from Rust test output. Each
// function below names the Rust function it covers. The table expectations follow comfy_table's ASCII_FULL
// layout (the default of Table::new()), see data_structures.h.

#include "curator/third_party/cosmos_xenna/scheduling/data_structures.h"

#include <cstddef>
#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

using curator::cosmos_xenna::scheduling::Solution;
using curator::cosmos_xenna::scheduling::StageMeasurements;
using curator::cosmos_xenna::scheduling::StageSolution;
using curator::cosmos_xenna::scheduling::TaskMeasurement;
using curator::cosmos_xenna::scheduling::Measurements;
using curator::cosmos_xenna::scheduling::Problem;
using curator::cosmos_xenna::scheduling::ProblemStage;
using curator::cosmos_xenna::scheduling::ProblemStageState;
using curator::cosmos_xenna::scheduling::ProblemState;
using curator::cosmos_xenna::scheduling::ProblemStateAndSolution;
using curator::cosmos_xenna::scheduling::ProblemWorkerGroupState;
using curator::cosmos_xenna::scheduling::ClusterResources;
using curator::cosmos_xenna::scheduling::CpuOnly;
using curator::cosmos_xenna::scheduling::FixedUtil;
using curator::cosmos_xenna::scheduling::GpuAllocation;
using curator::cosmos_xenna::scheduling::NodeResources;
using curator::cosmos_xenna::scheduling::Worker;
using curator::cosmos_xenna::scheduling::WorkerGroup;
using curator::cosmos_xenna::scheduling::WorkerResources;
using curator::cosmos_xenna::scheduling::WorkerShape;

// assert! equivalent: a failed check throws, the runner records it and moves on to the next test.
int g_checks = 0;

void check(bool condition, const std::string& message) {
    ++g_checks;
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// Rust panic!: the port throws std::logic_error with the same message.
void check_logic_error(const std::function<void()>& fn, const std::string& expected_message,
                       const std::string& name) {
    std::string actual;
    bool threw = false;
    try {
        fn();
    } catch (const std::logic_error& error) {
        threw = true;
        actual = error.what();
    }
    check(threw, name + ": expected std::logic_error, nothing was thrown");
    check(actual == expected_message, name + ": message is '" + actual + "', expected '" + expected_message + "'");
}

template <typename T>
std::string to_text(const T& value) {
    std::ostringstream os;
    os << value;
    return os.str();
}

// A WorkerResources on `node` with `cpus` CPUs and the given GPU allocations.
WorkerResources allocation(const std::string& node, double cpus, std::vector<GpuAllocation> gpus = {}) {
    return WorkerResources(node, FixedUtil::from_num(cpus), std::move(gpus));
}

ProblemWorkerGroupState group(const std::string& id, std::vector<WorkerResources> allocations) {
    return ProblemWorkerGroupState(id, std::move(allocations));
}

// The state used by several Display checks: stage 0 ("decode") with one worker "w0" on node-a.
ProblemState one_worker_state() {
    ProblemStageState stage("decode", {group("w0", {allocation("node-a", 2.0, {GpuAllocation(0, FixedUtil::from_num(0.5))})})},
                            4, false);
    return ProblemState({stage});
}

// Expected text of Display for one_worker_state(). Column widths: Stage 5, Worker ID 9, Node 6, CPUs 4,
// GPUs 6 (the widest cell or header in each column).
const char* const kOneWorkerStateTable =
    "+-------+-----------+--------+------+--------+\n"
    "| Stage | Worker ID | Node   | CPUs | GPUs   |\n"
    "+============================================+\n"
    "| 0     | w0        | node-a | 2.00 | 0:0.50 |\n"
    "+-------+-----------+--------+------+--------+";

// --------------------
// ProblemStage
// --------------------

// Rust: ProblemStage::new(name, stage_batch_size, worker_shape, requested_num_workers, over_provision_factor)
void test_problem_stage_new() {
    ProblemStage stage("decode", 8, WorkerShape::make_cpu_only(CpuOnly(FixedUtil::from_num(2))));
    check(stage.name == "decode", "ProblemStage::new: name");
    check(stage.stage_batch_size == 8, "ProblemStage::new: stage_batch_size");
    check(stage.worker_shape.kind() == WorkerShape::Kind::CpuOnly, "ProblemStage::new: worker_shape kind");
    check(stage.worker_shape.cpu_only().num_cpus == FixedUtil::from_num(2), "ProblemStage::new: worker_shape cpus");
    check(!stage.has_requested_num_workers, "ProblemStage::new: requested_num_workers is None");
    check(!stage.has_over_provision_factor, "ProblemStage::new: over_provision_factor is None");

    // Some(4) and Some(1.5) for the two Options.
    ProblemStage with_options = stage;
    with_options.has_requested_num_workers = true;
    with_options.requested_num_workers = 4;
    with_options.has_over_provision_factor = true;
    with_options.over_provision_factor = 1.5f;
    check(with_options.has_requested_num_workers && with_options.requested_num_workers == 4,
          "ProblemStage::new: requested_num_workers is Some(4)");
    check(with_options.has_over_provision_factor && with_options.over_provision_factor == 1.5f,
          "ProblemStage::new: over_provision_factor is Some(1.5)");
    check(stage.has_requested_num_workers == false, "ProblemStage clone is independent of the original");
}

// --------------------
// ProblemWorkerGroupState
// --------------------

// Rust: ProblemWorkerGroupState::py_new(id, resources)
void test_problem_worker_group_state_py_new() {
    ProblemWorkerGroupState state("g1", {allocation("node-a", 2.0, {GpuAllocation(0, FixedUtil::from_num(0.5))})});
    check(state.id == "g1", "py_new: id");
    check(state.resources.size() == 1, "py_new: one resource");
    check(state.resources[0].node == "node-a", "py_new: node");
    check(state.resources[0].cpus == FixedUtil::from_num(2.0), "py_new: cpus");
    check(state.resources[0].gpus.size() == 1 && state.resources[0].gpus[0].offset == 0,
          "py_new: gpu allocation");
}

// Rust: ProblemWorkerGroupState::make_from_worker_group_state(state: WorkerGroup)
void test_make_from_worker_group_state() {
    const WorkerResources a1 = allocation("node-a", 1.0);
    const WorkerResources a2 = allocation("node-b", 3.0, {GpuAllocation(1, FixedUtil::from_num(0.25))});
    WorkerGroup source;
    source.id = "g-src";
    source.stage_name = "stage-x";
    source.allocations = {a1, a2};

    const ProblemWorkerGroupState state = ProblemWorkerGroupState::make_from_worker_group_state(source);
    check(state.id == "g-src", "make_from_worker_group_state: id copied from WorkerGroup::id");
    check(state.resources == source.allocations,
          "make_from_worker_group_state: resources are WorkerGroup::allocations, both entries in order");
}

// Rust: ProblemWorkerGroupState::make_from_worker_state(state: Worker)
void test_make_from_worker_state() {
    const WorkerResources a1 = allocation("node-a", 2.5, {GpuAllocation(0, FixedUtil::from_num(1.0))});
    const Worker worker("w7", "stage-x", a1);

    const ProblemWorkerGroupState state = ProblemWorkerGroupState::make_from_worker_state(worker);
    check(state.id == "w7", "make_from_worker_state: id copied from Worker::id");
    check(state.resources.size() == 1, "make_from_worker_state: vec![allocation] has one entry");
    check(state.resources[0] == a1, "make_from_worker_state: the entry is Worker::allocation");
}

// Rust: ProblemWorkerGroupState::to_worker_group(&self, stage_name) -> WorkerGroup
void test_to_worker_group() {
    const ProblemWorkerGroupState state = group("g", {allocation("node-a", 1.0), allocation("node-b", 2.0)});
    const WorkerGroup out = state.to_worker_group("stage-x");
    check(out.id == "g", "to_worker_group: id");
    check(out.stage_name == "stage-x", "to_worker_group: stage_name is the argument");
    check(out.allocations == state.resources, "to_worker_group: all allocations are kept");
    check(state.resources.size() == 2, "to_worker_group: self is not modified");
}

// Rust: ProblemWorkerGroupState::to_worker(&self, stage_name) -> Worker, one allocation
void test_to_worker() {
    const WorkerResources a1 = allocation("node-a", 4.0, {GpuAllocation(2, FixedUtil::from_num(0.75))});
    const ProblemWorkerGroupState state = group("w3", {a1});
    const Worker out = state.to_worker("stage-x");
    check(out.id == "w3", "to_worker: id");
    check(out.stage_name == "stage-x", "to_worker: stage_name is the argument");
    check(out.allocation == a1, "to_worker: allocation is resources[0]");
}

// Rust: to_worker panics with "Cannot convert ProblemWorkerGroupState to Worker if there are multiple allocations"
void test_to_worker_multiple_allocations_panics() {
    const ProblemWorkerGroupState state = group("w4", {allocation("node-a", 1.0), allocation("node-b", 1.0)});
    check_logic_error([&state]() { state.to_worker("stage-x"); },
                      "Cannot convert ProblemWorkerGroupState to Worker if there are multiple allocations",
                      "to_worker with two allocations");
}

// Rust: to_worker indexes resources[0] and panics on an empty Vec (not covered by the Rust message above).
void test_to_worker_no_allocations_panics() {
    const ProblemWorkerGroupState state = group("w5", {});
    check_logic_error([&state]() { state.to_worker("stage-x"); },
                      "index out of bounds: the len is 0 but the index is 0", "to_worker with no allocations");
}

// --------------------
// ProblemStageState
// --------------------

// Rust: ProblemStageState::py_new(stage_name, worker_groups, slots_per_worker, is_finished) and num_workers()
void test_problem_stage_state_new_and_num_workers() {
    const ProblemStageState empty("s", {}, 4, false);
    check(empty.stage_name == "s", "ProblemStageState::py_new: stage_name");
    check(empty.slots_per_worker == 4, "ProblemStageState::py_new: slots_per_worker");
    check(!empty.is_finished, "ProblemStageState::py_new: is_finished");
    check(empty.num_workers() == 0, "num_workers: no worker groups");

    const ProblemStageState three("t", {group("a", {}), group("b", {}), group("c", {})}, 2, true);
    check(three.num_workers() == 3, "num_workers: three worker groups");
    check(three.is_finished, "ProblemStageState::py_new: is_finished true");
}

// --------------------
// ProblemState
// --------------------

// Rust: ProblemState::new(stages)
void test_problem_state_new() {
    const ProblemState state({ProblemStageState("first", {}, 1, false), ProblemStageState("second", {}, 2, true)});
    check(state.stages.size() == 2, "ProblemState::new: two stages");
    check(state.stages[0].stage_name == "first", "ProblemState::new: order kept (first)");
    check(state.stages[1].stage_name == "second", "ProblemState::new: order kept (second)");
}

// Rust: impl Display for ProblemState (fmt)
void test_problem_state_display() {
    // Case A: one worker with one GPU allocation.
    check(to_text(one_worker_state()) == kOneWorkerStateTable, "ProblemState Display: one worker table");

    // Case B: two stages. Group "g" has two allocations (ids g-0, g-1), the second on two GPUs. Group "h" has no
    // GPUs, so its GPU cell is empty. The stage column is the index of the stage in the state.
    ProblemStageState s0("first",
                         {group("g", {allocation("n1", 1.0), allocation("n2", 0.5,
                                                                        {GpuAllocation(1, FixedUtil::from_num(0.25)),
                                                                         GpuAllocation(0, FixedUtil::from_num(1.0))})})},
                         2, false);
    ProblemStageState s1("second", {group("h", {allocation("n1", 3.0)})}, 1, false);
    const std::string two_stages = to_text(ProblemState({s0, s1}));
    const std::string expected_two_stages =
        "+-------+-----------+------+------+----------------+\n"
        "| Stage | Worker ID | Node | CPUs | GPUs           |\n"
        "+==================================================+\n"
        "| 0     | g-0       | n1   | 1.00 |                |\n"
        "|-------+-----------+------+------+----------------|\n"
        "| 0     | g-1       | n2   | 0.50 | 1:0.25, 0:1.00 |\n"
        "|-------+-----------+------+------+----------------|\n"
        "| 1     | h         | n1   | 3.00 |                |\n"
        "+-------+-----------+------+------+----------------+";
    check(two_stages == expected_two_stages, "ProblemState Display: two stages, multi-allocation ids, GPU list");

    // Case C: no stages, so only the header.
    const std::string empty_table =
        "+-------+-----------+------+------+------+\n"
        "| Stage | Worker ID | Node | CPUs | GPUs |\n"
        "+========================================+\n"
        "+-------+-----------+------+------+------+";
    check(to_text(ProblemState()) == empty_table, "ProblemState Display: no stages gives the header only");
}

// Rust: impl Display for ProblemState, GPU text is format!("{}:{:.2}", offset, used_fraction), where used_fraction
// is a fixed::FixedU32 and {:.2} rounds the exact value half to even.
void test_problem_state_display_gpu_fraction_rounding() {
    ProblemStageState stage("s", {group("x", {allocation("n", 1.0, {GpuAllocation(0, FixedUtil::from_num(0.125)),
                                                                    GpuAllocation(1, FixedUtil::from_num(0.375)),
                                                                    GpuAllocation(2, FixedUtil::from_num(0.5))})})},
                            1, false);
    const std::string text = to_text(ProblemState({stage}));
    // 0.125 and 0.375 are exact ties at the second decimal: 0.12 (2 is even), 0.38 (7 is odd, rounds up).
    check(text.find("| 0:0.12, 1:0.38, 2:0.50 |") != std::string::npos,
          "ProblemState Display: GPU fractions rounded half to even");
}

// --------------------
// Problem
// --------------------

// Rust: Problem::py_new(cluster_resources, stages)
void test_problem_py_new() {
    NodeResources node = NodeResources::make_uniform(8, 2);
    ClusterResources cluster;
    cluster.nodes["node1"] = node;
    const Problem problem(cluster, {ProblemStage("decode", 4, WorkerShape::make_cpu_only(CpuOnly(FixedUtil::from_num(1))))});
    check(problem.cluster_resources.num_nodes() == 1, "Problem::py_new: cluster_resources");
    check(problem.stages.size() == 1 && problem.stages[0].name == "decode", "Problem::py_new: stages");
}

// --------------------
// Solution
// --------------------

// Rust: StageSolution::new(slots_per_worker)
void test_stage_solution_new() {
    const StageSolution stage(4);
    check(stage.slots_per_worker == 4, "StageSolution::new: slots_per_worker");
    check(stage.new_workers.empty(), "StageSolution::new: new_workers is empty");
    check(stage.deleted_workers.empty(), "StageSolution::new: deleted_workers is empty");
}

// Rust: Solution::num_new_workers_per_stage and num_deleted_workers_per_stage
void test_solution_num_workers_per_stage() {
    StageSolution s0(1);
    s0.new_workers = {group("a", {allocation("n", 1.0)}), group("b", {allocation("n", 1.0)})};
    StageSolution s1(2);
    s1.deleted_workers = {group("c", {allocation("n", 1.0)}), group("d", {allocation("n", 1.0)}),
                          group("e", {allocation("n", 1.0)})};
    StageSolution s2(3);
    s2.new_workers = {group("f", {allocation("n", 1.0)})};
    s2.deleted_workers = {group("g", {allocation("n", 1.0)})};

    Solution solution;
    solution.stages = {s0, s1, s2};
    check(solution.num_new_workers_per_stage() == std::vector<std::size_t>({2, 0, 1}),
          "num_new_workers_per_stage: [2, 0, 1]");
    check(solution.num_deleted_workers_per_stage() == std::vector<std::size_t>({0, 3, 1}),
          "num_deleted_workers_per_stage: [0, 3, 1]");

    const Solution empty;
    check(empty.num_new_workers_per_stage().empty(), "num_new_workers_per_stage: no stages gives empty");
    check(empty.num_deleted_workers_per_stage().empty(), "num_deleted_workers_per_stage: no stages gives empty");
}

// Rust: impl Display for Solution, empty stages
void test_solution_display_no_changes() {
    check(to_text(Solution()) == "No changes in allocation", "Solution Display: empty stages text");
}

// Rust: impl Display for Solution, New before Deleted within a stage; multi-allocation ids; GPU cells
void test_solution_display_changes() {
    StageSolution s0(1);
    s0.new_workers = {group("n0", {allocation("node-a", 1.0)})};
    s0.deleted_workers = {group("d0", {allocation("node-b", 0.5, {GpuAllocation(1, FixedUtil::from_num(1.0))})})};
    StageSolution s1(1);  // no changes, so no rows for stage 1
    StageSolution s2(2);
    s2.new_workers = {group("n2", {allocation("node-c", 2.0, {GpuAllocation(0, FixedUtil::from_num(0.5))}),
                                   allocation("node-c", 1.0)})};

    Solution solution;
    solution.stages = {s0, s1, s2};
    const std::string expected =
        "+-------+---------+-----------+--------+------+--------+\n"
        "| Stage | Action  | Worker ID | Node   | CPUs | GPUs   |\n"
        "+======================================================+\n"
        "| 0     | New     | n0        | node-a | 1.00 |        |\n"
        "|-------+---------+-----------+--------+------+--------|\n"
        "| 0     | Deleted | d0        | node-b | 0.50 | 1:1.00 |\n"
        "|-------+---------+-----------+--------+------+--------|\n"
        "| 2     | New     | n2-0      | node-c | 2.00 | 0:0.50 |\n"
        "|-------+---------+-----------+--------+------+--------|\n"
        "| 2     | New     | n2-1      | node-c | 1.00 |        |\n"
        "+-------+---------+-----------+--------+------+--------+";
    check(to_text(solution) == expected, "Solution Display: changes table");
}

// Rust: impl Display for Solution, stages present but no worker changes: the header only, not the empty text
void test_solution_display_no_worker_changes() {
    Solution solution;
    solution.stages = {StageSolution(4)};
    const std::string expected =
        "+-------+--------+-----------+------+------+------+\n"
        "| Stage | Action | Worker ID | Node | CPUs | GPUs |\n"
        "+=================================================+\n"
        "+-------+--------+-----------+------+------+------+";
    check(to_text(solution) == expected, "Solution Display: stages without changes give the header only");
}

// --------------------
// ProblemStateAndSolution
// --------------------

// Rust: impl Display for ProblemStateAndSolution (fmt)
void test_problem_state_and_solution_display() {
    const ProblemStateAndSolution bundle(one_worker_state(), Solution());
    const std::string expected = std::string("Problem State and Result:\nState:\n") + kOneWorkerStateTable +
                                 "\nResult:\nNo changes in allocation";
    check(to_text(bundle) == expected, "ProblemStateAndSolution Display: state table then 'No changes in allocation'");
}

// --------------------
// Measurements
// --------------------

// Rust: TaskMeasurement::new(start_time, end_time, num_returns) and duration()
void test_task_measurement_duration() {
    const TaskMeasurement task(1.25, 4.0, 2);
    check(task.start_time == 1.25 && task.end_time == 4.0 && task.num_returns == 2, "TaskMeasurement::new: fields");
    check(task.duration() == 2.75, "TaskMeasurement::duration: end_time - start_time");
    check(TaskMeasurement(10.5, 10.5, 0).duration() == 0.0, "TaskMeasurement::duration: zero length");
    check(TaskMeasurement(5.0, 3.0, 1).duration() == -2.0, "TaskMeasurement::duration: no clamping, end before start");
}

// Rust: StageMeasurements::new(task_measurements)
void test_stage_measurements_new() {
    const StageMeasurements stage({TaskMeasurement(0.0, 1.0, 1), TaskMeasurement(2.0, 5.0, 3)});
    check(stage.task_measurements.size() == 2, "StageMeasurements::new: two tasks");
    check(stage.task_measurements[1].duration() == 3.0, "StageMeasurements::new: task order kept");
    check(StageMeasurements().task_measurements.empty(), "StageMeasurements default: no tasks");
}

// Rust: Measurements::new(time, stages)
void test_measurements_new() {
    const Measurements measurements(100.5, {StageMeasurements({TaskMeasurement(1.0, 2.0, 1)}), StageMeasurements()});
    check(measurements.time == 100.5, "Measurements::new: time");
    check(measurements.stages.size() == 2, "Measurements::new: two stages");
    check(measurements.stages[0].task_measurements[0].duration() == 1.0, "Measurements::new: nested duration");
    check(measurements.stages[1].task_measurements.empty(), "Measurements::new: second stage has no tasks");
}

struct TestCase {
    const char* name;
    void (*run)();
};

}  // namespace

int main() {
    const TestCase tests[] = {
        {"test_problem_stage_new", test_problem_stage_new},
        {"test_problem_worker_group_state_py_new", test_problem_worker_group_state_py_new},
        {"test_make_from_worker_group_state", test_make_from_worker_group_state},
        {"test_make_from_worker_state", test_make_from_worker_state},
        {"test_to_worker_group", test_to_worker_group},
        {"test_to_worker", test_to_worker},
        {"test_to_worker_multiple_allocations_panics", test_to_worker_multiple_allocations_panics},
        {"test_to_worker_no_allocations_panics", test_to_worker_no_allocations_panics},
        {"test_problem_stage_state_new_and_num_workers", test_problem_stage_state_new_and_num_workers},
        {"test_problem_state_new", test_problem_state_new},
        {"test_problem_state_display", test_problem_state_display},
        {"test_problem_state_display_gpu_fraction_rounding", test_problem_state_display_gpu_fraction_rounding},
        {"test_problem_py_new", test_problem_py_new},
        {"test_stage_solution_new", test_stage_solution_new},
        {"test_solution_num_workers_per_stage", test_solution_num_workers_per_stage},
        {"test_solution_display_no_changes", test_solution_display_no_changes},
        {"test_solution_display_changes", test_solution_display_changes},
        {"test_solution_display_no_worker_changes", test_solution_display_no_worker_changes},
        {"test_problem_state_and_solution_display", test_problem_state_and_solution_display},
        {"test_task_measurement_duration", test_task_measurement_duration},
        {"test_stage_measurements_new", test_stage_measurements_new},
        {"test_measurements_new", test_measurements_new},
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
    std::cout << (total - failures) << "/" << total << " data_structures tests passed (" << g_checks
              << " checks)\n";
    return failures == 0 ? 0 : 1;
}
