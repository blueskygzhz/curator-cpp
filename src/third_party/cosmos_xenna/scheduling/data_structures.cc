// Port of cosmos-xenna v0.2.0 scheduling/data_structures.rs. Scope, error model and the Display layout are
// documented in data_structures.h.

#include "curator/third_party/cosmos_xenna/scheduling/data_structures.h"

#include <cstdio>
#include <stdexcept>
#include <utility>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// Rust format!("{:.2}", resource.cpus.to_num::<f32>()).
std::string format_cpus(FixedUtil cpus) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%.2f", static_cast<double>(cpus.to_f32()));
    return buf;
}

// Rust format!("{:.2}", FixedUtil). fixed's Display formats the exact value bits / 2^16 and rounds half to
// even. The division by 2^16 is exact in double, and glibc printf also rounds exact ties to even.
std::string format_gpu_fraction(FixedUtil fraction) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%.2f", static_cast<double>(fraction.to_bits()) / 65536.0);
    return buf;
}

// The text of one WorkerResources entry of a worker group, shared by the two tables.
struct AllocationLine {
    std::string worker_id;
    std::string node;
    std::string cpus;
    std::string gpus;
};

// One line per allocation, as Rust's Display loops do: GPU entries "offset:fraction" joined by ", ", and the
// worker id gets "-<index>" when the group has more than one allocation.
std::vector<AllocationLine> allocation_lines(const ProblemWorkerGroupState& group) {
    std::vector<AllocationLine> lines;
    for (std::size_t alloc_idx = 0; alloc_idx < group.resources.size(); ++alloc_idx) {
        const WorkerResources& resource = group.resources[alloc_idx];

        std::string gpu_alloc;
        for (std::size_t i = 0; i < resource.gpus.size(); ++i) {
            if (i > 0) {
                gpu_alloc += ", ";
            }
            gpu_alloc += std::to_string(resource.gpus[i].offset) + ":" +
                         format_gpu_fraction(resource.gpus[i].used_fraction);
        }

        AllocationLine line;
        line.worker_id = group.resources.size() > 1 ? group.id + "-" + std::to_string(alloc_idx) : group.id;
        line.node = resource.node;
        line.cpus = format_cpus(resource.cpus);
        line.gpus = gpu_alloc;
        lines.push_back(line);
    }
    return lines;
}

// One horizontal line of comfy_table's ASCII_FULL preset: the left edge, then a run of `fill` over each
// column (width + 2 for the padding), with `joint` between columns, then the right edge.
std::string border_line(const std::vector<std::size_t>& widths, char fill, char joint, char edge) {
    std::string line(1, edge);
    for (std::size_t i = 0; i < widths.size(); ++i) {
        if (i > 0) {
            line += joint;
        }
        line += std::string(widths[i] + 2, fill);
    }
    line += edge;
    return line;
}

// One row of cells: "| cell | cell |", each cell left aligned in its column with one space of padding on
// each side.
std::string content_line(const std::vector<std::size_t>& widths, const std::vector<std::string>& cells) {
    std::string line = "|";
    for (std::size_t i = 0; i < cells.size(); ++i) {
        if (i > 0) {
            line += "|";
        }
        line += " " + cells[i] + std::string(widths[i] - cells[i].size(), ' ') + " ";
    }
    line += "|";
    return line;
}

// Renders the table as comfy_table's ASCII_FULL preset does (Table::new() with no preset change): top and bottom
// rules "+---+", a "+===+" rule under the header, "|---+---|" between data rows. Lines are joined with "\n" and
// there is no trailing newline, as in comfy_table's Display. Widths are counted in bytes.
std::string render_table(const std::vector<std::string>& header,
                         const std::vector<std::vector<std::string>>& rows) {
    std::vector<std::size_t> widths(header.size());
    for (std::size_t i = 0; i < header.size(); ++i) {
        widths[i] = header[i].size();
    }
    for (const auto& row : rows) {
        for (std::size_t i = 0; i < row.size() && i < widths.size(); ++i) {
            if (row[i].size() > widths[i]) {
                widths[i] = row[i].size();
            }
        }
    }

    std::vector<std::string> lines;
    lines.push_back(border_line(widths, '-', '+', '+'));
    lines.push_back(content_line(widths, header));
    lines.push_back(border_line(widths, '=', '=', '+'));
    for (std::size_t r = 0; r < rows.size(); ++r) {
        lines.push_back(content_line(widths, rows[r]));
        if (r + 1 < rows.size()) {
            lines.push_back(border_line(widths, '-', '+', '|'));
        }
    }
    lines.push_back(border_line(widths, '-', '+', '+'));

    std::string out;
    for (std::size_t i = 0; i < lines.size(); ++i) {
        if (i > 0) {
            out += "\n";
        }
        out += lines[i];
    }
    return out;
}

}  // namespace

// --------------------
// ProblemStage
// --------------------

ProblemStage::ProblemStage(std::string stage_name, std::size_t batch_size, WorkerShape shape)
    : name(std::move(stage_name)), stage_batch_size(batch_size), worker_shape(std::move(shape)) {}

// --------------------
// ProblemWorkerGroupState
// --------------------

ProblemWorkerGroupState::ProblemWorkerGroupState(std::string group_id, std::vector<WorkerResources> allocations)
    : id(std::move(group_id)), resources(std::move(allocations)) {}

ProblemWorkerGroupState ProblemWorkerGroupState::make_from_worker_group_state(const WorkerGroup& state) {
    return ProblemWorkerGroupState(state.id, state.allocations);
}

ProblemWorkerGroupState ProblemWorkerGroupState::make_from_worker_state(const Worker& state) {
    return ProblemWorkerGroupState(state.id, std::vector<WorkerResources>{state.allocation});
}

WorkerGroup ProblemWorkerGroupState::to_worker_group(const std::string& stage_name) const {
    WorkerGroup group;
    group.id = id;
    group.stage_name = stage_name;
    group.allocations = resources;
    return group;
}

Worker ProblemWorkerGroupState::to_worker(const std::string& stage_name) const {
    if (resources.size() > 1) {
        throw std::logic_error(
            "Cannot convert ProblemWorkerGroupState to Worker if there are multiple allocations");
    }
    if (resources.empty()) {
        // Rust: resources[0] on an empty Vec panics with this message.
        throw std::logic_error("index out of bounds: the len is 0 but the index is 0");
    }
    return Worker(id, stage_name, resources[0]);
}

// --------------------
// ProblemStageState
// --------------------

ProblemStageState::ProblemStageState(std::string name, std::vector<ProblemWorkerGroupState> groups,
                                     std::size_t slots, bool finished)
    : stage_name(std::move(name)), worker_groups(std::move(groups)), slots_per_worker(slots), is_finished(finished) {}

std::size_t ProblemStageState::num_workers() const { return worker_groups.size(); }

// --------------------
// ProblemState
// --------------------

ProblemState::ProblemState(std::vector<ProblemStageState> stage_states) : stages(std::move(stage_states)) {}

// --------------------
// Problem
// --------------------

Problem::Problem(ClusterResources cluster, std::vector<ProblemStage> stage_list)
    : cluster_resources(std::move(cluster)), stages(std::move(stage_list)) {}

// --------------------
// Solution
// --------------------

StageSolution::StageSolution(std::size_t slots) : slots_per_worker(slots) {}

std::vector<std::size_t> Solution::num_new_workers_per_stage() const {
    std::vector<std::size_t> counts;
    counts.reserve(stages.size());
    for (const StageSolution& stage : stages) {
        counts.push_back(stage.new_workers.size());
    }
    return counts;
}

std::vector<std::size_t> Solution::num_deleted_workers_per_stage() const {
    std::vector<std::size_t> counts;
    counts.reserve(stages.size());
    for (const StageSolution& stage : stages) {
        counts.push_back(stage.deleted_workers.size());
    }
    return counts;
}

// --------------------
// ProblemStateAndSolution
// --------------------

ProblemStateAndSolution::ProblemStateAndSolution(ProblemState current_state, Solution solution)
    : state(std::move(current_state)), result(std::move(solution)) {}

// --------------------
// Measurements
// --------------------

TaskMeasurement::TaskMeasurement(double start, double end, std::uint32_t returns)
    : start_time(start), end_time(end), num_returns(returns) {}

double TaskMeasurement::duration() const { return end_time - start_time; }

StageMeasurements::StageMeasurements(std::vector<TaskMeasurement> tasks) : task_measurements(std::move(tasks)) {}

Measurements::Measurements(double timestamp, std::vector<StageMeasurements> stage_measurements)
    : time(timestamp), stages(std::move(stage_measurements)) {}

// --------------------
// Display
// --------------------

std::ostream& operator<<(std::ostream& os, const ProblemState& state) {
    std::vector<std::vector<std::string>> rows;
    for (std::size_t stage_idx = 0; stage_idx < state.stages.size(); ++stage_idx) {
        for (const ProblemWorkerGroupState& group : state.stages[stage_idx].worker_groups) {
            for (const AllocationLine& line : allocation_lines(group)) {
                rows.push_back({std::to_string(stage_idx), line.worker_id, line.node, line.cpus, line.gpus});
            }
        }
    }
    return os << render_table({"Stage", "Worker ID", "Node", "CPUs", "GPUs"}, rows);
}

std::ostream& operator<<(std::ostream& os, const Solution& solution) {
    if (solution.stages.empty()) {
        return os << "No changes in allocation";
    }
    std::vector<std::vector<std::string>> rows;
    for (std::size_t stage_idx = 0; stage_idx < solution.stages.size(); ++stage_idx) {
        const StageSolution& stage = solution.stages[stage_idx];
        const std::string index = std::to_string(stage_idx);
        for (const ProblemWorkerGroupState& group : stage.new_workers) {
            for (const AllocationLine& line : allocation_lines(group)) {
                rows.push_back({index, "New", line.worker_id, line.node, line.cpus, line.gpus});
            }
        }
        for (const ProblemWorkerGroupState& group : stage.deleted_workers) {
            for (const AllocationLine& line : allocation_lines(group)) {
                rows.push_back({index, "Deleted", line.worker_id, line.node, line.cpus, line.gpus});
            }
        }
    }
    return os << render_table({"Stage", "Action", "Worker ID", "Node", "CPUs", "GPUs"}, rows);
}

std::ostream& operator<<(std::ostream& os, const ProblemStateAndSolution& state_and_solution) {
    os << "Problem State and Result:\n";
    os << "State:\n" << state_and_solution.state << "\n";
    os << "Result:\n" << state_and_solution.result;
    return os;
}

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
